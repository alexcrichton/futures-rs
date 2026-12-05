//! Tests for `FutureExt::remote_handle` / `RemoteHandle`.
//!
//! Regression tests for https://github.com/rust-lang/futures-rs/issues/2900:
//! polling a `RemoteHandle` after its `Remote` was dropped must fail loudly
//! with a readable message instead of an empty (silent) panic.

use futures::future::{self, FutureExt};
use std::panic::AssertUnwindSafe;

fn panic_message(err: Box<dyn std::any::Any + Send>) -> Option<String> {
    if let Some(s) = err.downcast_ref::<String>() {
        Some(s.clone())
    } else if let Some(s) = err.downcast_ref::<&str>() {
        Some((*s).to_string())
    } else {
        None
    }
}

#[test]
fn remote_handle_panics_with_message_after_remote_dropped() {
    let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
        futures::executor::block_on(async {
            let f = std::future::pending::<()>();
            let (remote, remote_handle) = f.remote_handle();
            // Poll `remote` at least once, then drop it without completing.
            future::select(remote, std::future::ready(())).await;
            remote_handle.await
        });
    }));

    let err = result.expect_err("polling RemoteHandle after Remote was dropped should panic");
    let msg = panic_message(err)
        .expect("panic payload should be a readable message, not a silent non-string payload");
    assert!(
        msg.contains("Remote"),
        "panic message should say the Remote was dropped, got: {msg:?}",
        msg = msg
    );
}

#[test]
fn remote_handle_returns_value_when_remote_completes() {
    let value = futures::executor::block_on(async {
        let (remote, remote_handle) = future::ready(42).remote_handle();
        let ((), value) = future::join(remote, remote_handle).await;
        value
    });
    assert_eq!(value, 42);
}
