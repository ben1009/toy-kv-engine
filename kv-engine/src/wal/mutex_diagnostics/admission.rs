//! Bounded bypass for ownership shared by async and synchronous writers. The queue lock only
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

use crate::sync_primitives::AtomicU8;
use std::sync::atomic::Ordering;

const HELD: u8 = 1;
const QUEUED: u8 = 2;
// A running writer can fill a scheduling gap, but after two such grants
// the head owns the next turn until it accepts or cancels.
const MAX_BYPASSES: u8 = 2;

#[derive(Default)]
struct State {
    bypasses: u8,
    notified: bool,
    next: u64,
    queue: VecDeque<(u64, Arc<Waker>)>,
}

#[derive(Default)]
pub(super) struct Gate {
    flags: AtomicU8,
    waiters: Mutex<State>,
}

impl State {
    fn notify_head(&mut self) -> Option<Arc<Waker>> {
        if self.notified {
            return None;
        }
        let wake = self.queue.front()?.1.clone();
        self.notified = true;
        Some(wake)
    }

    fn advance(&mut self) {
        self.bypasses = 0;
        self.notified = false;
    }
}

pub(super) struct Permit<'a>(&'a Gate);

impl Gate {
    #[cfg(any(feature = "bench", all(test, target_os = "linux")))]
    pub(super) fn queued(&self) -> usize {
        self.state().queue.len()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        #[cfg(all(test, loom))]
        return self.waiters.lock().unwrap();
        #[cfg(not(all(test, loom)))]
        self.waiters.lock()
    }

    pub(super) fn try_enter(&self) -> Option<Permit<'_>> {
        match self
            .flags
            .compare_exchange(0, HELD, Ordering::Acquire, Ordering::Relaxed)
        {
            Ok(_) => Some(Permit(self)),
            Err(QUEUED) => {
                let mut s = self.state();
                if s.bypasses == MAX_BYPASSES {
                    return None;
                }
                self.flags
                    .compare_exchange(QUEUED, HELD | QUEUED, Ordering::Acquire, Ordering::Relaxed)
                    .ok()?;
                s.bypasses += 1;
                Some(Permit(self))
            }
            Err(_) => None,
        }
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
            signal.wait();
        }
    }
}

#[derive(Default)]
struct Signal {
    ready: signal::Mutex<bool>,
    changed: signal::Condvar,
}

impl Signal {
    fn wait(&self) {
        let mut ready = self.ready.lock().unwrap();
        while !*ready {
            ready = self.changed.wait(ready).unwrap();
        }
        *ready = false;
    }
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
        // Register and observe ownership in one RMW. A racing release
        // either observes QUEUED and takes the queue lock, or has already
        // made ownership available to this poll.
        let old = this.gate.flags.fetch_or(QUEUED, Ordering::Acquire);
        let head = s.queue.front().map(|w| w.0) == this.id;
        if old & HELD == 0 && (head || s.bypasses < MAX_BYPASSES) {
            // QUEUED excludes fast CAS until we publish the new owner.
            let removed = this.id.take().map(|id| {
                let i = s
                    .queue
                    .iter()
                    .position(|w| w.0 == id)
                    .expect("registered writer");
                s.queue.remove(i).unwrap()
            });
            if head {
                s.advance();
            } else {
                s.bypasses += 1;
            }
            let flags = if s.queue.is_empty() {
                HELD
            } else {
                HELD | QUEUED
            };
            this.gate.flags.store(flags, Ordering::Relaxed);
            drop(s);
            drop(removed);
            return Poll::Ready(Permit(this.gate));
        }
        // A selected writer may lose the race to a running writer. Arm
        // its next wake before dropping the queue lock.
        if head {
            s.notified = false;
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
        if index == 0 {
            s.advance();
        }
        let next = if s.queue.is_empty() {
            self.gate.flags.fetch_and(!QUEUED, Ordering::Relaxed);
            None
        } else if index == 0 && self.gate.flags.load(Ordering::Acquire) & HELD == 0 {
            s.notify_head()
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
        // Publish the critical section before scheduling anyone. Keep
        // QUEUED set so all barging decisions share the same bypass budget.
        if self.0.flags.fetch_and(!HELD, Ordering::Release) & QUEUED == 0 {
            return;
        }
        let mut s = self.0.state();
        let next = if self.0.flags.load(Ordering::Acquire) & HELD == 0 {
            s.notify_head()
        } else {
            None
        };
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
    fn bounded_bypass_and_rearm() {
        model(|| {
            let gate = Gate::default();
            let owner = gate.try_enter().unwrap();
            let mut head = Box::pin(gate.enter());
            let (n, w) = notice();
            let mut cx = Context::from_waker(&w);
            assert!(head.as_mut().poll(&mut cx).is_pending());
            drop(owner);
            for _ in 0..MAX_BYPASSES {
                assert!(n.0.swap(false, Ordering::AcqRel));
                let running = gate.try_enter().expect("unused scheduling gap");
                assert!(head.as_mut().poll(&mut cx).is_pending());
                drop(running);
            }
            assert!(gate.try_enter().is_none());
            assert!(n.0.load(Ordering::Acquire));
            let Poll::Ready(p) = head.as_mut().poll(&mut cx) else {
                panic!("starved head")
            };
            assert!(gate.try_enter().is_none());
            drop(p);
            assert!(gate.try_enter().is_some());
        });
    }

    #[test]
    fn concurrent_ownership() {
        model(|| {
            let gate = Shared::new(Gate::default());
            let active = Shared::new(AtomicBool::new(false));
            let write = |gate: Shared<Gate>, active: Shared<AtomicBool>| {
                let _p = gate.blocking();
                assert!(!active.swap(true, Ordering::SeqCst));
                thread::yield_now();
                assert!(active.swap(false, Ordering::SeqCst));
            };
            let g = gate.clone();
            let a = active.clone();
            let other = thread::spawn(move || write(g, a));
            write(gate, active);
            other.join().unwrap();
        });
    }

    #[test]
    fn mixed_sync_async_handoff() {
        model(|| {
            let gate = Shared::new(Gate::default());
            let owner = gate.try_enter().unwrap();
            let mut head = Box::pin(gate.enter());
            let n = Arc::new(Signal::default());
            let w = Waker::from(n.clone());
            let mut cx = Context::from_waker(&w);
            assert!(head.as_mut().poll(&mut cx).is_pending());
            let other = gate.clone();
            let sync = thread::spawn(move || {
                let _owner = other.blocking();
                assert!(other.try_enter().is_none());
            });
            drop(owner);
            // An arriving sync writer may already own the gate. Drive
            // the head only on an actual notification, like an executor.
            loop {
                n.wait();
                if let Poll::Ready(p) = head.as_mut().poll(&mut cx) {
                    assert!(gate.try_enter().is_none());
                    drop(p);
                    break;
                }
            }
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
            let Poll::Ready(p) = second.as_mut().poll(&mut cx) else {
                panic!("lost handoff")
            };
            assert!(gate.try_enter().is_none());
            drop(p);
            assert!(gate.try_enter().is_some());
        });
    }
}
