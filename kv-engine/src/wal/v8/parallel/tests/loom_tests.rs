use super::*;
use loom::{model, sync::atomic::AtomicBool, thread};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll, Wake, Waker},
};

struct Notification(AtomicBool);

impl Wake for Notification {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

fn poll(
    f: &mut WalV8AsyncResourceCreditFuture,
    wake: &Arc<Notification>,
) -> Poll<Result<WalV8AsyncResourceCredit>> {
    Pin::new(f).poll(&mut Context::from_waker(&Waker::from(wake.clone())))
}

fn idle(c: &WalV8ParallelCoordinator) {
    assert_eq!(c.inner.credit_in_use(), (0, 0));
    assert_eq!(c.inner.credit_waiters_pending.load(Ordering::Acquire), 0);
    assert_eq!(c.async_credit_waiters_len_for_test(), 0);
}

#[test]
fn packed_limits() {
    for (tickets, bytes) in [(1, 8), (2, 6), (2, 8)] {
        model(move || {
            let c = window(tickets, bytes);
            let other = c.clone();
            let t = thread::spawn(move || other.inner.try_acquire_credit_uncontended(&other, 5));
            let a = c.inner.try_acquire_credit_uncontended(&c, 3);
            let b = t.join().unwrap();
            let count = usize::from(a.is_some()) + usize::from(b.is_some());
            assert_eq!(count, if tickets == 2 && bytes == 8 { 2 } else { 1 });
            assert_eq!(
                c.inner.credit_in_use(),
                (
                    count,
                    if count == 2 {
                        8
                    } else if a.is_some() {
                        3
                    } else {
                        5
                    }
                )
            );
            drop((a, b));
            idle(&c);
        });
    }
}

#[test]
fn release_during_registration() {
    model(|| {
        let c = window(1, 8);
        let held = c.acquire_resource_credit_blocking(8).unwrap();
        let mut f = c.acquire_async_resource_credit(5);
        let wake = Arc::new(Notification(AtomicBool::new(false)));
        let t = thread::spawn(move || drop(held));
        let result = poll(&mut f, &wake);
        t.join().unwrap();
        let result = if result.is_pending() {
            assert!(wake.0.load(Ordering::Acquire), "lost wakeup");
            poll(&mut f, &wake)
        } else {
            result
        };
        assert!(matches!(&result, Poll::Ready(Ok(_))));
        drop(result);
        idle(&c);
    });
}

#[test]
fn cancel_head_during_release() {
    model(|| {
        let c = window(1, 8);
        let held = c.acquire_resource_credit_blocking(8).unwrap();
        let mut head = c.acquire_async_resource_credit(8);
        let mut next = c.acquire_async_resource_credit(2);
        let wake = Arc::new(Notification(AtomicBool::new(false)));
        assert!(poll(&mut head, &Arc::new(Notification(AtomicBool::new(false)))).is_pending());
        assert!(poll(&mut next, &wake).is_pending());
        let t = thread::spawn(move || drop(held));
        drop(head);
        t.join().unwrap();
        assert!(wake.0.load(Ordering::Acquire));
        assert!(matches!(poll(&mut next, &wake), Poll::Ready(Ok(_))));
        idle(&c);
    });
}

#[test]
fn terminal_races_reservation_and_registration() {
    for poison in [false, true] {
        for full in [false, true] {
            model(move || {
                let c = window(1, 8);
                let held = full.then(|| c.acquire_resource_credit_blocking(8).unwrap());
                let mut f = c.acquire_async_resource_credit(4);
                let wake = Arc::new(Notification(AtomicBool::new(false)));
                let other = c.clone();
                let t = thread::spawn(move || {
                    if poison {
                        other.poison()
                    } else {
                        other.close()
                    }
                });
                let result = poll(&mut f, &wake);
                t.join().unwrap();
                if result.is_pending() {
                    assert!(wake.0.load(Ordering::Acquire));
                    assert!(matches!(poll(&mut f, &wake), Poll::Ready(Err(_))));
                } else if full {
                    assert!(matches!(&result, Poll::Ready(Err(_))));
                }
                drop((held, result));
                assert!(matches!(
                    poll(&mut c.acquire_async_resource_credit(4), &wake),
                    Poll::Ready(Err(_))
                ));
                idle(&c);
            });
        }
    }
}

// The real coordinator constructor exceeds Loom's default coroutine stack in debug builds.
fn window(tickets: usize, bytes: u64) -> WalV8ParallelCoordinator {
    thread::Builder::new()
        .stack_size(512 * 1024)
        .spawn(move || coordinator_with_byte_limit(tickets, bytes).unwrap())
        .unwrap()
        .join()
        .unwrap()
}

// A busy native point attempt returns its credit and must join behind an
// existing waiter on retry. Cancellation can race that second registration.
#[test]
fn retry_after_busy_sequencer() {
    model(|| {
        let c = window(1, 8);
        let held = c.acquire_resource_credit_blocking(8).unwrap();
        let mut head = c.acquire_async_resource_credit(8);
        let head_wake = Arc::new(Notification(AtomicBool::new(false)));
        assert!(poll(&mut head, &head_wake).is_pending());
        drop(held);
        assert!(head_wake.0.load(Ordering::Acquire));
        let mut retry = c.acquire_async_resource_credit(8);
        let wake = Arc::new(Notification(AtomicBool::new(false)));
        let cancelled = thread::spawn(move || drop(head));
        let result = poll(&mut retry, &wake);
        cancelled.join().unwrap();
        let result = if result.is_pending() {
            assert!(wake.0.load(Ordering::Acquire), "retry missed cancellation");
            poll(&mut retry, &wake)
        } else {
            result
        };
        assert!(matches!(&result, Poll::Ready(Ok(_))));
        drop(result);
        idle(&c);
    });
}
