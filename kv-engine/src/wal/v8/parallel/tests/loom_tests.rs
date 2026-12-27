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

#[test]
fn batch_release_races_cancel_and_claim() {
    model(|| {
        let c = window(2, 8);
        let held = c.acquire_resource_credit_blocking(8).unwrap();
        let mut head = c.acquire_async_resource_credit(5);
        let mut next = c.acquire_async_resource_credit(3);
        let wake = Arc::new(Notification(AtomicBool::new(false)));
        assert!(poll(&mut head, &wake).is_pending());
        assert!(poll(&mut next, &wake).is_pending());
        let release = thread::spawn(move || drop(held));
        let result = poll(&mut next, &wake);
        drop(head);
        release.join().unwrap();
        let claimed = if result.is_pending() {
            poll(&mut next, &wake)
        } else {
            result
        };
        assert!(matches!(claimed, Poll::Ready(Ok(_))));
        assert_eq!(c.inner.credit_in_use(), (1, 3));
        drop(claimed);
        idle(&c);
    });
}

#[test]
fn mixed_fifo_grant_races_async_cancellation() {
    model(|| {
        let c = window(2, 8);
        let held = c.acquire_resource_credit_blocking(8).unwrap();
        let wake = Arc::new(Notification(AtomicBool::new(false)));
        let mut first = c.acquire_async_resource_credit(4);
        assert!(poll(&mut first, &wake).is_pending());
        // Model the blocking caller's critical sections on either side of
        // the native condvar sleep, which Loom cannot schedule directly.
        let mut waiter = None;
        let reserve = |waiter: &mut Option<u64>| {
            let mut credit = c.inner.lock_credit_state();
            let acquired = c
                .inner
                .try_blocking_credit(&mut credit, 4, waiter, false)
                .unwrap();
            if acquired && waiter.is_some() {
                c.inner.refill_and_drop_credit_state(credit);
            }
            acquired
        };
        assert!(!reserve(&mut waiter));
        let mut last = c.acquire_async_resource_credit(5);
        assert!(poll(&mut last, &wake).is_pending());
        let release = thread::spawn(move || drop(held));
        drop(first);
        release.join().unwrap();
        assert!(reserve(&mut waiter));
        let blocking = WalV8AsyncResourceCredit {
            coordinator: c.clone(),
            bytes: 4,
            consumed: false,
        };
        assert!(poll(&mut last, &wake).is_pending());
        drop(blocking);
        assert!(matches!(poll(&mut last, &wake), Poll::Ready(Ok(_))));
        idle(&c);
    });
}
