//! Compatibility helpers for synchronous callers (tests, benchmarks, CLI tools)
//! during the async migration.  Prefer the async API in new code.
//!
//! Uses a thread-local Tokio `current_thread` runtime so callers do not pay
//! the cost of building a new runtime on every invocation.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

thread_local! {
    static RUNTIME: RefCell<Option<tokio::runtime::Runtime>> = const { RefCell::new(None) };
}

fn with_runtime<T>(f: impl FnOnce(&tokio::runtime::Runtime) -> T) -> T {
    RUNTIME.with(|cell| {
        let mut opt = cell.borrow_mut();
        if opt.is_none() {
            *opt = Some(
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("build thread-local tokio runtime"),
            );
        }

        f(opt.as_ref().unwrap())
    })
}

/// Run an async future to completion on a thread-local `current_thread` runtime.
///
/// # Panics
///
/// Panics if called from within an existing Tokio runtime context. Nesting
/// `block_on` inside an async task is unsound; use `.await` instead.
pub fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
    assert!(
        tokio::runtime::Handle::try_current().is_err(),
        "block_on called from within a tokio runtime; use .await instead"
    );

    with_runtime(|rt| rt.block_on(future))
}

/// Run a fallible async future to completion.
pub fn block_on_result<T, E>(
    future: impl std::future::Future<Output = Result<T, E>>,
) -> Result<T, E> {
    block_on(future)
}

/// Polls an owned future inline on the caller's task, and detaches it onto
/// `runtime` if the caller drops `InlineOrDetach` before completion.
///
/// This eliminates per-operation `tokio::spawn` overhead on the happy path
/// while preserving commit-continuation, `close()` drain, and runtime shutdown
/// semantics on caller cancellation.
pub(crate) struct InlineOrDetach<F>
where
    F: Future + Send + 'static,
{
    runtime: tokio::runtime::Handle,
    future: Option<Pin<Box<F>>>,
}

impl<F> InlineOrDetach<F>
where
    F: Future + Send + 'static,
{
    pub(crate) fn new(runtime: tokio::runtime::Handle, future: F) -> Self {
        Self {
            runtime,
            future: Some(Box::pin(future)),
        }
    }
}

impl<F> Future for InlineOrDetach<F>
where
    F: Future + Send + 'static,
{
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(mut fut) = self.future.take() else {
            panic!("InlineOrDetach polled after completion");
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready(output) => Poll::Ready(output),
            Poll::Pending => {
                self.future = Some(fut);
                Poll::Pending
            }
        }
    }
}

impl<F> Drop for InlineOrDetach<F>
where
    F: Future + Send + 'static,
{
    fn drop(&mut self) {
        if let Some(fut) = self.future.take() {
            self.runtime.spawn(async move {
                let _ = fut.await;
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn inline_or_detach_runs_inline_and_propagates_ok_and_err() {
        let handle = tokio::runtime::Handle::current();
        tokio::spawn(async move {
            let caller_id = tokio::task::try_id().expect("caller task id");

            let ok_res: Result<Option<tokio::task::Id>, &'static str> =
                InlineOrDetach::new(handle.clone(), async { Ok(tokio::task::try_id()) }).await;
            assert_eq!(ok_res, Ok(Some(caller_id)));

            let err_res: Result<(), (Option<tokio::task::Id>, &'static str)> =
                InlineOrDetach::new(handle, async { Err((tokio::task::try_id(), "boom")) }).await;
            assert_eq!(err_res, Err((Some(caller_id), "boom")));
        })
        .await
        .expect("spawned caller task");
    }

    #[tokio::test]
    async fn inline_or_detach_detaches_on_drop_and_completes_on_runtime() {
        let handle = tokio::runtime::Handle::current();
        tokio::spawn(async move {
            let (started_tx, started_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel::<()>();
            let (done_tx, done_rx) = oneshot::channel();
            let caller_id_cell = Arc::new(std::sync::Mutex::new(None));
            let caller_id_for_fut = Arc::clone(&caller_id_cell);

            let mut fut = Box::pin(InlineOrDetach::new(handle, async move {
                *caller_id_for_fut.lock().unwrap() = tokio::task::try_id();
                let _ = started_tx.send(());
                let _ = release_rx.await;
                let _ = done_tx.send(tokio::task::try_id());
            }));

            let caller_task_id = tokio::task::try_id().expect("caller task id");
            let poll_res = futures_poll_once(fut.as_mut()).await;
            assert!(poll_res.is_pending());
            started_rx.await.expect("inner future started");
            assert_eq!(*caller_id_cell.lock().unwrap(), Some(caller_task_id));

            // Drop the caller's future before completion; Drop must detach it.
            drop(fut);
            release_tx.send(()).expect("release detached future");

            let detached_task_id = tokio::time::timeout(std::time::Duration::from_secs(5), done_rx)
                .await
                .expect("detached future completed in time")
                .expect("done channel received")
                .expect("detached task id");
            assert_ne!(detached_task_id, caller_task_id);
        })
        .await
        .expect("spawned caller task");
    }

    #[tokio::test]
    async fn inline_or_detach_does_not_respawn_after_panic() {
        struct PanicOnce(Arc<AtomicUsize>);
        impl Future for PanicOnce {
            type Output = ();

            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
                self.0.fetch_add(1, Ordering::SeqCst);
                panic!("simulated poll panic");
            }
        }

        let polls = Arc::new(AtomicUsize::new(0));
        let handle = tokio::runtime::Handle::current();
        let fut = InlineOrDetach::new(handle, PanicOnce(Arc::clone(&polls)));
        let res = tokio::spawn(fut).await;
        assert!(res.is_err());
        assert!(res.unwrap_err().is_panic());
        tokio::task::yield_now().await;
        assert_eq!(polls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn inline_or_detach_drop_after_runtime_shutdown_cleans_up_without_panic() {
        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        let flag = DropFlag(Arc::clone(&dropped));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build test runtime");
        let handle = rt.handle().clone();
        let fut = InlineOrDetach::new(handle, async move {
            let _flag = flag;
            std::future::pending::<()>().await
        });
        rt.shutdown_background();
        drop(fut);
        assert!(dropped.load(Ordering::SeqCst));
    }

    async fn futures_poll_once<F: Future + Unpin>(mut fut: Pin<&mut F>) -> Poll<F::Output> {
        std::future::poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx))).await
    }
}
