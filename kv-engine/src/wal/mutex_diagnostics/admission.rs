//! FIFO ownership shared by async and synchronous writers. The queue lock only
//! protects registration and handoff. No caller code or wake runs under it.
use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
};

#[cfg(all(test, loom))]
use loom::sync::{self as signal, Mutex, MutexGuard};
#[cfg(not(all(test, loom)))]
use parking_lot::{Mutex, MutexGuard};
#[cfg(not(all(test, loom)))]
use std::sync as signal;

#[derive(Default)]
struct State {
    held: bool,
    next: u64,
    queue: VecDeque<(u64, Arc<Waker>)>,
}

#[derive(Default)]
pub(super) struct Gate(Mutex<State>);

pub(super) struct Permit<'a>(&'a Gate);

impl Gate {
    #[cfg(all(test, target_os = "linux"))]
    pub(super) fn queued(&self) -> usize {
        self.state().queue.len()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        #[cfg(all(test, loom))]
        return self.0.lock().unwrap();
        #[cfg(not(all(test, loom)))]
        self.0.lock()
    }

    pub(super) fn try_enter(&self) -> Option<Permit<'_>> {
        let mut s = self.state();
        if s.held || !s.queue.is_empty() {
            return None;
        }
        s.held = true;
        Some(Permit(self))
    }

    pub(super) async fn enter(&self) -> Permit<'_> {
        if let Some(p) = self.try_enter() {
            return p;
        }
        Wait {
            gate: self,
            id: None,
        }
        .await
    }

    pub(super) fn blocking(&self) -> Permit<'_> {
        if let Some(p) = self.try_enter() {
            return p;
        }
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(signal.clone());
        let mut wait = Wait {
            gate: self,
            id: None,
        };
        loop {
            if let Poll::Ready(p) = Pin::new(&mut wait).poll(&mut Context::from_waker(&waker)) {
                return p;
            }
            let mut ready = signal.ready.lock().unwrap();
            while !*ready {
                ready = signal.changed.wait(ready).unwrap();
            }
            *ready = false;
        }
    }
}

#[derive(Default)]
struct Signal {
    ready: signal::Mutex<bool>,
    changed: signal::Condvar,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        *self.ready.lock().unwrap() = true;
        self.changed.notify_one();
    }
}

struct Wait<'a> {
    gate: &'a Gate,
    id: Option<u64>,
}

impl<'a> Future for Wait<'a> {
    type Output = Permit<'a>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let wake = Arc::new(cx.waker().clone());
        let mut s = this.gate.state();
        // Recheck under the registration lock, including releases between
        // the optimistic attempt and the first poll.
        if !s.held && s.queue.front().map(|w| w.0) == this.id {
            s.held = true;
            let old = s.queue.pop_front();
            this.id = None;
            drop(s);
            drop(old);
            return Poll::Ready(Permit(this.gate));
        }
        if let Some(id) = this.id {
            let entry = s
                .queue
                .iter_mut()
                .find(|w| w.0 == id)
                .expect("registered writer");
            let old = std::mem::replace(&mut entry.1, wake);
            drop(s);
            drop(old);
        } else {
            let id = s.next;
            s.next = s.next.wrapping_add(1);
            s.queue.push_back((id, wake));
            this.id = Some(id);
        }
        Poll::Pending
    }
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        let Some(id) = self.id else { return };
        let mut s = self.gate.state();
        let index = s
            .queue
            .iter()
            .position(|w| w.0 == id)
            .expect("registered writer");
        let removed = s.queue.remove(index);
        let next = if index == 0 && !s.held {
            s.queue.front().map(|w| w.1.clone())
        } else {
            None
        };
        drop(s);
        drop(removed);
        if let Some(w) = next {
            w.wake_by_ref();
        }
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut s = self.0.state();
        s.held = false;
        // Leave the selected waiter at the front until it polls or cancels.
        // New arrivals cannot steal an outstanding handoff.
        let next = s.queue.front().map(|w| w.1.clone());
        drop(s);
        if let Some(w) = next {
            w.wake_by_ref();
        }
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use super::*;
    use loom::{
        model,
        sync::{
            Arc as Shared,
            atomic::{AtomicBool, Ordering},
        },
        thread,
    };

    struct Notice(AtomicBool);
    impl Wake for Notice {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }
    fn notice() -> (Arc<Notice>, Waker) {
        let n = Arc::new(Notice(AtomicBool::new(false)));
        (n.clone(), Waker::from(n))
    }

    #[test]
    fn mixed_sync_async_handoff() {
        model(|| {
            let gate = Shared::new(Gate::default());
            let owner = gate.try_enter().unwrap();
            let mut head = Box::pin(gate.enter());
            let (n, w) = notice();
            let mut cx = Context::from_waker(&w);
            assert!(head.as_mut().poll(&mut cx).is_pending());
            let other = gate.clone();
            let sync = thread::spawn(move || {
                let _owner = other.blocking();
                assert!(other.try_enter().is_none());
            });
            drop(owner);
            assert!(n.0.load(Ordering::Acquire));
            let Poll::Ready(p) = head.as_mut().poll(&mut cx) else {
                panic!("sync writer bypassed the head")
            };
            assert!(gate.try_enter().is_none());
            drop(p);
            sync.join().unwrap();
            assert!(gate.try_enter().is_some());
        });
    }

    #[test]
    fn registration_races_unlock() {
        model(|| {
            let gate = Shared::new(Gate::default());
            let owner = gate.try_enter().unwrap();
            let other = gate.clone();
            let waiter = thread::spawn(move || {
                let (n, w) = notice();
                let mut f = Box::pin(other.enter());
                let mut cx = Context::from_waker(&w);
                if let Poll::Ready(p) = f.as_mut().poll(&mut cx) {
                    drop(p);
                    return None;
                }
                Some(n)
            });
            drop(owner);
            // The pending future cancels before returning from the thread.
            drop(waiter.join().unwrap());
            assert!(gate.try_enter().is_some());
        });
    }

    #[test]
    fn no_lost_wakeup() {
        model(|| {
            let gate = Shared::new(Gate::default());
            let other = gate.clone();
            let (tx, rx) = loom::sync::mpsc::channel();
            let owner = thread::spawn(move || {
                let _owner = other.try_enter().unwrap();
                tx.send(()).unwrap();
            });
            rx.recv().unwrap();
            let (n, w) = notice();
            let mut cx = Context::from_waker(&w);
            let mut f = Box::pin(gate.enter());
            let result = f.as_mut().poll(&mut cx);
            owner.join().unwrap();
            if result.is_pending() {
                assert!(n.0.load(Ordering::Acquire));
                assert!(gate.try_enter().is_none());
                assert!(f.as_mut().poll(&mut cx).is_ready());
            }
        });
    }

    #[test]
    fn cancellation_hands_off_fifo() {
        model(|| {
            let gate = Shared::new(Gate::default());
            let other = gate.clone();
            let (tx, rx) = loom::sync::mpsc::channel();
            let owner = thread::spawn(move || {
                let _owner = other.try_enter().unwrap();
                tx.send(()).unwrap();
                thread::park();
            });
            rx.recv().unwrap();
            let mut head = Box::pin(gate.enter());
            let mut second = Box::pin(gate.enter());
            let (_, first) = notice();
            let (n, w) = notice();
            let mut cx = Context::from_waker(&w);
            assert!(
                head.as_mut()
                    .poll(&mut Context::from_waker(&first))
                    .is_pending()
            );
            assert!(second.as_mut().poll(&mut cx).is_pending());
            owner.thread().unpark();
            drop(head);
            owner.join().unwrap();
            assert!(n.0.load(Ordering::Acquire));
            assert!(gate.try_enter().is_none());
            let Poll::Ready(p) = second.as_mut().poll(&mut cx) else {
                panic!("lost handoff")
            };
            assert!(gate.try_enter().is_none());
            drop(p);
            assert!(gate.try_enter().is_some());
        });
    }
}
