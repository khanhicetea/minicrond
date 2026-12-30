//! Panic isolation boundary matching Go's `internal/fault`.

use std::backtrace::Backtrace;
use std::fmt;
use std::panic::{self, AssertUnwindSafe};

#[derive(Debug)]
pub struct PanicError {
    pub message: String,
    pub stack: String,
}

impl fmt::Display for PanicError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "panic: {}", self.message)
    }
}

impl std::error::Error for PanicError {}

/// Executes `f`, converting any unwinding panic into a `PanicError` with a stack trace.
pub fn call<T, E, F>(f: F) -> Result<Result<T, E>, PanicError>
where
    F: FnOnce() -> Result<T, E>,
{
    match panic::catch_unwind(AssertUnwindSafe(f)) {
        Ok(res) => Ok(res),
        Err(payload) => {
            let message = if let Some(s) = payload.downcast_ref::<&str>() {
                (*s).to_string()
            } else if let Some(s) = payload.downcast_ref::<String>() {
                s.clone()
            } else {
                "unknown panic payload".to_string()
            };
            let stack = Backtrace::force_capture().to_string();
            Err(PanicError { message, stack })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catches_panic_with_message_and_stack() {
        let res: Result<Result<(), &str>, PanicError> = call(|| {
            panic!("boom");
        });
        let err = res.unwrap_err();
        assert_eq!(err.to_string(), "panic: boom");
        assert!(!err.stack.is_empty());
    }

    #[test]
    fn passes_ordinary_results_through() {
        let ok: Result<Result<i32, &str>, PanicError> = call(|| Ok(42));
        assert_eq!(ok.unwrap().unwrap(), 42);
        let err: Result<Result<i32, &str>, PanicError> = call(|| Err("nope"));
        assert_eq!(err.unwrap().unwrap_err(), "nope");
    }
}
