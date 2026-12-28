use pyo3::exceptions::PyException;
use pyo3::prelude::*;

use luna_core::http::RestError;

pyo3::create_exception!(_native, LunaNativeError, PyException, "Base class for errors raised by the native core.");
pyo3::create_exception!(
    _native,
    RequestsHalted,
    LunaNativeError,
    "Requests stopped to stay under Discord's invalid request limit."
);
pyo3::create_exception!(
    _native,
    TokenRejected,
    LunaNativeError,
    "Discord rejected the token; authenticated requests are disabled."
);
pyo3::create_exception!(
    _native,
    DeadWebhook,
    LunaNativeError,
    "The webhook returned 404 before and is not called again."
);
pyo3::create_exception!(_native, InvalidRoute, LunaNativeError, "A route template or parameter was rejected.");
pyo3::create_exception!(_native, TransportError, LunaNativeError, "The request failed before Discord answered.");
pyo3::create_exception!(_native, SnapshotError, LunaNativeError, "A snapshot could not be read or written.");
pyo3::create_exception!(_native, GatewayError, LunaNativeError, "The shard manager rejected an operation.");
pyo3::create_exception!(_native, RedisError, LunaNativeError, "A Redis operation failed.");
pyo3::create_exception!(_native, VoiceError, LunaNativeError, "A voice connection or track failed.");
pyo3::create_exception!(_native, DatabaseError, LunaNativeError, "A luna.database operation failed.");
pyo3::create_exception!(_native, MeshError, LunaNativeError, "A cluster mesh link or request failed.");
pyo3::create_exception!(
    _native,
    MeshRemoteError,
    MeshError,
    "The cluster that handled a mesh request reported an error. Arguments: (message, cluster, text)."
);

/// Halted and dead-webhook errors carry a second argument (seconds to wait, webhook id).
pub fn rest(err: RestError) -> PyErr {
    let message = err.to_string();
    match err {
        RestError::Halted(wait) => RequestsHalted::new_err((message, wait.as_secs_f64())),
        RestError::TokenRejected => TokenRejected::new_err(message),
        RestError::DeadWebhook(id) => DeadWebhook::new_err((message, id)),
        RestError::Route(_) => InvalidRoute::new_err(message),
        RestError::Config(_) => pyo3::exceptions::PyValueError::new_err(message),
        RestError::Transport(_) => TransportError::new_err(message),
    }
}

/// Like [`rest`], with the details also set as attributes. `route` is "METHOD /template", never IDs or tokens.
pub fn rest_on(err: RestError, route: &str) -> PyErr {
    let retry_after = match &err {
        RestError::Halted(wait) => Some(wait.as_secs_f64()),
        _ => None,
    };
    let webhook_id = match &err {
        RestError::DeadWebhook(id) => Some(*id),
        _ => None,
    };
    let py_err = rest(err);

    Python::attach(|py| {
        let exception = py_err.value(py);

        // Failures are ignored: a missing attribute is better than replacing the real error.
        let _ = exception.setattr("route", route);
        if let Some(retry_after) = retry_after {
            let _ = exception.setattr("retry_after", retry_after);
        }
        if let Some(webhook_id) = webhook_id {
            let _ = exception.setattr("webhook_id", webhook_id);
        }
    });

    py_err
}

pub fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = module.py();
    module.add("LunaNativeError", py.get_type::<LunaNativeError>())?;
    module.add("RequestsHalted", py.get_type::<RequestsHalted>())?;
    module.add("TokenRejected", py.get_type::<TokenRejected>())?;
    module.add("DeadWebhook", py.get_type::<DeadWebhook>())?;
    module.add("InvalidRoute", py.get_type::<InvalidRoute>())?;
    module.add("TransportError", py.get_type::<TransportError>())?;
    module.add("SnapshotError", py.get_type::<SnapshotError>())?;
    module.add("GatewayError", py.get_type::<GatewayError>())?;
    module.add("RedisError", py.get_type::<RedisError>())?;
    module.add("VoiceError", py.get_type::<VoiceError>())?;
    module.add("DatabaseError", py.get_type::<DatabaseError>())?;
    module.add("MeshError", py.get_type::<MeshError>())?;
    module.add("MeshRemoteError", py.get_type::<MeshRemoteError>())?;

    // Class-level defaults, so the attributes exist on errors that did not come through `rest_on`.
    for error_type in [
        py.get_type::<RequestsHalted>(),
        py.get_type::<TokenRejected>(),
        py.get_type::<DeadWebhook>(),
        py.get_type::<TransportError>(),
    ] {
        error_type.setattr("route", py.None())?;
    }
    py.get_type::<RequestsHalted>().setattr("retry_after", 0.0)?;
    py.get_type::<DeadWebhook>().setattr("webhook_id", py.None())?;
    Ok(())
}
