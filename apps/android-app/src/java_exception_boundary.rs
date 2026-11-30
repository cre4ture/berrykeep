use anyhow::{Context, Result};
use jni::{JNIEnv, objects::JString};

/// Native worker threads have no Java caller to receive a pending exception.
/// Consume it before detaching from the VM, preserving its details as a Rust error.
pub(crate) fn with_java_exception_boundary<T>(
    env: &mut JNIEnv<'_>,
    operation: impl FnOnce(&mut JNIEnv<'_>) -> Result<T>,
) -> Result<T> {
    let result = operation(env);
    let Some(description) = take_pending_java_exception_description(env)? else {
        return result;
    };
    match result {
        Ok(_) => Err(anyhow::anyhow!(description)),
        Err(error) => Err(error).context(description),
    }
}

fn take_pending_java_exception_description(env: &mut JNIEnv<'_>) -> Result<Option<String>> {
    let exception = env.exception_occurred()?;
    if exception.is_null() {
        return Ok(None);
    }
    env.exception_clear()?;
    let description = (|| -> Result<String> {
        let value = env
            .call_method(&exception, "toString", "()Ljava/lang/String;", &[])?
            .l()?;
        Ok(env.get_string(&JString::from(value))?.into())
    })();
    // Even Throwable.toString can throw. Never let that secondary exception escape.
    env.exception_clear()?;
    let description =
        description.unwrap_or_else(|_| "Java exception (description unavailable)".into());
    Ok(Some(description))
}

/// Convert stream failures before cleanup can replace the pending Java exception.
pub(crate) fn java_io_error(env: &mut JNIEnv<'_>, error: jni::errors::Error) -> std::io::Error {
    let description = match take_pending_java_exception_description(env) {
        Ok(Some(description)) => description,
        Ok(None) => error.to_string(),
        Err(capture_error) => {
            format!("{error}; failed to capture Java exception: {capture_error:#}")
        }
    };
    std::io::Error::other(description)
}

/// Keep a pending operation exception intact while running best-effort cleanup.
/// Cleanup exceptions are consumed and returned separately, so a Drop implementation
/// can ignore them without discarding completed work or hiding the primary error.
pub(crate) fn with_java_cleanup(
    env: &mut JNIEnv<'_>,
    cleanup: impl FnOnce(&mut JNIEnv<'_>) -> Result<()>,
) -> Result<()> {
    let operation_exception = env.exception_occurred()?;
    env.exception_clear()?;
    let cleanup_result = with_java_exception_boundary(env, cleanup);
    if !operation_exception.is_null() {
        env.throw(operation_exception)?;
    }
    cleanup_result
}
