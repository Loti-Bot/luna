use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::PyBytes;

use luna_core::http::{Attachment, Auth, RestClient as CoreClient, RestConfig, RestRequest};
use luna_core::ratelimit::{InvalidRequestConfig, Lane, Route};

use crate::errors;

mod complete;

use complete::Completer;

#[pyclass(frozen, module = "luna._native")]
pub struct RestResponse {
    #[pyo3(get)]
    status: u16,
    body: Bytes,
    #[pyo3(get)]
    retry_after: Option<f64>,
    #[pyo3(get)]
    request_id: Option<String>,
}

#[pymethods]
impl RestResponse {
    #[getter]
    fn body<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.body)
    }

    fn __repr__(&self) -> String {
        format!("RestResponse(status={}, body=<{} bytes>)", self.status, self.body.len())
    }
}

#[pyclass(frozen, module = "luna._native", get_all)]
pub struct RestStats {
    requests: u64,
    success: u64,
    client_errors: u64,
    server_errors: u64,
    rate_limited: u64,
    global_rate_limited: u64,
    shared_rate_limited: u64,
    transport_errors: u64,
    halted: u64,
    invalid_unauthorized: u32,
    invalid_forbidden: u32,
    invalid_too_many_requests: u32,
    invalid_total: u32,
    invalid_limit: u32,
    buckets: usize,
    token_rejected: bool,
    /// This process's current share of the global limit, per second.
    global_per_second: u32,
    urgent_requests: u64,
    urgent_queued: usize,
    /// Seconds urgent requests spent waiting for the global limit, summed.
    urgent_waited: f64,
    normal_requests: u64,
    normal_queued: usize,
    normal_waited: f64,
}

#[pyclass(frozen, module = "luna._native")]
pub struct RestClient {
    inner: Arc<CoreClient>,
    completer: Completer,
}

fn authorize(mut request: RestRequest, bearer: Option<&str>, authenticated: bool) -> PyResult<RestRequest> {
    match (bearer, authenticated) {
        (Some(token), true) => request.with_bearer(token).map_err(errors::rest),
        (Some(_), false) => Err(PyValueError::new_err("a bearer request is authenticated by definition")),
        (None, true) => Ok(request),
        (None, false) => {
            request.auth = Auth::None;
            Ok(request)
        }
    }
}

#[pymethods]
impl RestClient {
    #[new]
    #[pyo3(signature = (
        token, *, base_url = None, user_agent = None, global_per_second = 50, invalid_limit = 10_000,
        invalid_warn_ratio = 0.5, invalid_halt_ratio = 0.9, max_retries = 3, timeout = 30.0, halt_on_unauthorized = true,
    ))]
    #[expect(clippy::too_many_arguments)]
    fn new(
        token: &str,
        base_url: Option<String>,
        user_agent: Option<String>,
        global_per_second: u32,
        invalid_limit: u32,
        invalid_warn_ratio: f32,
        invalid_halt_ratio: f32,
        max_retries: u32,
        timeout: f64,
        halt_on_unauthorized: bool,
    ) -> PyResult<Self> {
        if !(0.0..=1.0).contains(&invalid_halt_ratio) || !(0.0..=1.0).contains(&invalid_warn_ratio) {
            return Err(PyValueError::new_err("ratios must be between 0 and 1"));
        }
        if !timeout.is_finite() || timeout <= 0.0 {
            return Err(PyValueError::new_err("timeout must be positive"));
        }

        let mut config = RestConfig::new(token);
        if let Some(base_url) = base_url {
            config.base_url = base_url;
        }
        if let Some(user_agent) = user_agent {
            config.user_agent = user_agent;
        }
        config.global_per_second = global_per_second;
        config.invalid = InvalidRequestConfig {
            limit: invalid_limit,
            warn_ratio: invalid_warn_ratio,
            halt_ratio: invalid_halt_ratio,
            ..InvalidRequestConfig::default()
        };
        config.max_retries = max_retries;
        config.timeout = Duration::from_secs_f64(timeout);
        config.halt_on_unauthorized = halt_on_unauthorized;

        let _guard = pyo3_async_runtimes::tokio::get_runtime().enter();
        let inner = CoreClient::new(config).map_err(errors::rest)?;
        Ok(Self { inner, completer: Completer::default() })
    }

    /// `files` holds `(field, filename, data, content_type)`. `bearer` sends the request with a
    /// user's OAuth2 access token instead of the bot token; `authenticated=False` sends neither.
    /// `headers` only accepts `x-` names.
    #[pyo3(signature = (
        method, template, params, *, query = Vec::new(), json = None, form = Vec::new(), files = Vec::new(),
        reason = None, authenticated = true, bearer = None, headers = Vec::new(), urgent = false,
    ))]
    #[expect(clippy::too_many_arguments)]
    fn request<'py>(
        &self,
        py: Python<'py>,
        method: &str,
        template: &str,
        params: Vec<(String, String)>,
        query: Vec<(String, String)>,
        json: Option<Vec<u8>>,
        form: Vec<(String, String)>,
        files: Vec<(String, String, PyBackedBytes, Option<String>)>,
        reason: Option<String>,
        authenticated: bool,
        bearer: Option<String>,
        headers: Vec<(String, String)>,
        urgent: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let params: Vec<(&str, &str)> = params.iter().map(|(name, value)| (name.as_str(), value.as_str())).collect();
        let route =
            Route::new(method, template, &params).map_err(|error| errors::InvalidRoute::new_err(error.to_string()))?;

        let mut request = RestRequest::new(route);
        request.query = query;
        request.json = json.map(Bytes::from);
        request.form = form;
        request.files = files
            .into_iter()
            // Borrows the Python bytes object: attachments run to many megabytes, and retries reuse the buffer.
            .map(|(field, filename, data, content_type)| Attachment {
                field,
                filename,
                content_type,
                data: Bytes::from_owner(data),
            })
            .collect();
        request.reason = reason;
        request.lane = if urgent { Lane::Urgent } else { Lane::Normal };
        request = authorize(request, bearer.as_deref(), authenticated)?;
        for (name, value) in &headers {
            request = request.with_header(name, value).map_err(errors::rest)?;
        }

        let route_key = request.route.route_key().to_owned();
        let client = Arc::clone(&self.inner);
        self.completer.spawn(py, async move { client.execute(request).await }, move |py, result| {
            let response = result.map_err(|error| errors::rest_on(error, &route_key))?;

            RestResponse {
                status: response.status,
                body: response.body,
                retry_after: response.retry_after.map(|delay| delay.as_secs_f64()),
                request_id: response.request_id,
            }
            .into_py_any(py)
        })
    }

    fn stats(&self) -> RestStats {
        let stats = self.inner.stats();

        RestStats {
            requests: stats.requests,
            success: stats.success,
            client_errors: stats.client_errors,
            server_errors: stats.server_errors,
            rate_limited: stats.rate_limited,
            global_rate_limited: stats.global_rate_limited,
            shared_rate_limited: stats.shared_rate_limited,
            transport_errors: stats.transport_errors,
            halted: stats.halted,
            invalid_unauthorized: stats.invalid_window.unauthorized,
            invalid_forbidden: stats.invalid_window.forbidden,
            invalid_too_many_requests: stats.invalid_window.too_many_requests,
            invalid_total: stats.invalid_window.total(),
            invalid_limit: stats.invalid_limit,
            buckets: stats.buckets,
            token_rejected: stats.token_rejected,
            global_per_second: stats.global.per_second,
            urgent_requests: stats.global.urgent.requests,
            urgent_queued: stats.global.urgent.queued,
            urgent_waited: stats.global.urgent.waited.as_secs_f64(),
            normal_requests: stats.global.normal.requests,
            normal_queued: stats.global.normal.queued,
            normal_waited: stats.global.normal.waited.as_secs_f64(),
        }
    }

    /// Moves this client's share of the global limit, for workers that split one token's budget.
    fn set_global_per_second(&self, per_second: u32) {
        self.inner.set_global_per_second(per_second);
    }

    /// Drops idle rate limit buckets. Returns how many were removed.
    fn sweep(&self) -> usize {
        self.inner.sweep()
    }
}
