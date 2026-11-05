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
    let msg = err.to_string();
    match err {
        RestError::Halted(wait) => RequestsHalted::new_err((msg, wait.as_secs_f64())),
        RestError::TokenRejected => TokenRejected::new_err(msg),
        RestError::DeadWebhook(id) => DeadWebhook::new_err((msg, id)),
        RestError::Route(_) => InvalidRoute::new_err(msg),
        RestError::Config(_) => pyo3::exceptions::PyValueError::new_err(msg),
        RestError::Transport(_) => TransportError::new_err(msg),
    }
}

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = m.py();
    m.add("LunaNativeError", py.get_type::<LunaNativeError>())?;
    m.add("RequestsHalted", py.get_type::<RequestsHalted>())?;
    m.add("TokenRejected", py.get_type::<TokenRejected>())?;
    m.add("DeadWebhook", py.get_type::<DeadWebhook>())?;
    m.add("InvalidRoute", py.get_type::<InvalidRoute>())?;
    m.add("TransportError", py.get_type::<TransportError>())?;
    m.add("SnapshotError", py.get_type::<SnapshotError>())?;
    m.add("GatewayError", py.get_type::<GatewayError>())?;
    m.add("RedisError", py.get_type::<RedisError>())?;
    m.add("VoiceError", py.get_type::<VoiceError>())?;
    m.add("DatabaseError", py.get_type::<DatabaseError>())?;
    m.add("MeshError", py.get_type::<MeshError>())?;
    m.add("MeshRemoteError", py.get_type::<MeshRemoteError>())?;
    Ok(())
}
