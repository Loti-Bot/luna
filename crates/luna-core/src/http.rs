//! REST client that enforces every Discord limit before a request leaves the process.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue, RETRY_AFTER, USER_AGENT};
use reqwest::multipart::{Form, Part};
use serde::Deserialize;

use crate::ratelimit::bucket::parse_seconds;
use crate::ratelimit::{
    BucketHeaders, Buckets, GlobalLimiter, GuardState, InvalidKind, InvalidRequestConfig, InvalidRequestGuard, InvalidSnapshot, Route,
    RouteError,
};

pub const DEFAULT_BASE_URL: &str = "https://discord.com/api/v10";
const MAX_DEAD_WEBHOOKS: usize = 10_000;
const MAX_REASON_LEN: usize = 512;

#[derive(Clone)]
pub struct RestConfig {
    pub token: String,
    pub base_url: String,
    pub user_agent: String,
    pub global_per_second: u32,
    pub invalid: InvalidRequestConfig,
    pub max_retries: u32,
    pub timeout: Duration,
    /// Stop sending authenticated requests after the first 401. A rejected token fails every
    /// request, and each failure counts toward the invalid request ban.
    pub halt_on_unauthorized: bool,
}

impl std::fmt::Debug for RestConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestConfig")
            .field("token", &"<redacted>")
            .field("base_url", &self.base_url)
            .field("global_per_second", &self.global_per_second)
            .field("max_retries", &self.max_retries)
            .finish_non_exhaustive()
    }
}

impl RestConfig {
    #[must_use]
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
            base_url: DEFAULT_BASE_URL.to_owned(),
            user_agent: format!("DiscordBot (https://github.com/parelite/luna, {})", env!("CARGO_PKG_VERSION")),
            global_per_second: 50,
            invalid: InvalidRequestConfig::default(),
            max_retries: 3,
            timeout: Duration::from_secs(30),
            halt_on_unauthorized: true,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Attachment {
    pub filename: String,
    pub content_type: Option<String>,
    pub data: Bytes,
}

#[derive(Debug, Clone)]
pub struct RestRequest {
    pub route: Route,
    pub query: Vec<(String, String)>,
    pub json: Option<Bytes>,
    pub files: Vec<Attachment>,
    pub reason: Option<String>,
    pub authenticated: bool,
}

impl RestRequest {
    #[must_use]
    pub fn new(route: Route) -> Self {
        Self { route, query: Vec::new(), json: None, files: Vec::new(), reason: None, authenticated: true }
    }
}

#[derive(Debug, Clone)]
pub struct RestResponse {
    pub status: u16,
    pub body: Bytes,
    pub retry_after: Option<Duration>,
}

#[derive(Debug, thiserror::Error)]
pub enum RestError {
    #[error("requests halted for {0:?}: the invalid request budget (401/403/429) is nearly exhausted")]
    Halted(Duration),
    #[error("the bot token was rejected with 401; authenticated requests are disabled")]
    TokenRejected,
    #[error("webhook {0} returned 404 earlier; refusing to call it again")]
    DeadWebhook(u64),
    #[error(transparent)]
    Route(#[from] RouteError),
    #[error("invalid configuration: {0}")]
    Config(String),
    #[error("transport error: {0}")]
    Transport(String),
}

#[derive(Debug, Default)]
struct Counters {
    requests: AtomicU64,
    success: AtomicU64,
    client_errors: AtomicU64,
    server_errors: AtomicU64,
    rate_limited: AtomicU64,
    global_rate_limited: AtomicU64,
    shared_rate_limited: AtomicU64,
    transport_errors: AtomicU64,
    halted: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct RestStats {
    pub requests: u64,
    pub success: u64,
    pub client_errors: u64,
    pub server_errors: u64,
    pub rate_limited: u64,
    pub global_rate_limited: u64,
    pub shared_rate_limited: u64,
    pub transport_errors: u64,
    pub halted: u64,
    pub invalid_window: InvalidSnapshot,
    pub invalid_limit: u32,
    pub buckets: usize,
    pub token_rejected: bool,
}

#[derive(Deserialize)]
struct RateLimitBody {
    retry_after: Option<f64>,
    #[serde(default)]
    global: bool,
}

#[derive(Debug)]
pub struct RestClient {
    http: reqwest::Client,
    base_url: String,
    auth: HeaderValue,
    config: RestConfig,
    global: GlobalLimiter,
    buckets: Buckets,
    guard: InvalidRequestGuard,
    token_rejected: AtomicBool,
    dead_webhooks: Mutex<HashSet<u64>>,
    counters: Counters,
}

impl RestClient {
    pub fn new(config: RestConfig) -> Result<Arc<Self>, RestError> {
        crate::install_crypto_provider();
        let base_url = validate_base_url(&config.base_url)?;
        let token = config.token.trim();
        let token = token.strip_prefix("Bot ").unwrap_or(token);
        if token.is_empty() {
            return Err(RestError::Config("token is empty".into()));
        }
        let mut auth = HeaderValue::from_str(&format!("Bot {token}"))
            .map_err(|_| RestError::Config("token contains characters that are not valid in a header".into()))?;
        auth.set_sensitive(true);

        let mut default_headers = HeaderMap::new();
        default_headers.insert(
            USER_AGENT,
            HeaderValue::from_str(&config.user_agent).map_err(|_| RestError::Config("invalid user agent".into()))?,
        );
        let http = reqwest::Client::builder()
            .default_headers(default_headers)
            .timeout(config.timeout)
            .redirect(reqwest::redirect::Policy::none())
            .https_only(base_url.starts_with("https://"))
            .build()
            .map_err(|e| RestError::Config(e.to_string()))?;

        Ok(Arc::new(Self {
            http,
            base_url,
            auth,
            global: GlobalLimiter::new(config.global_per_second),
            buckets: Buckets::default(),
            guard: InvalidRequestGuard::new(config.invalid),
            token_rejected: AtomicBool::new(false),
            dead_webhooks: Mutex::new(HashSet::new()),
            counters: Counters::default(),
            config,
        }))
    }

    #[must_use]
    pub fn stats(&self) -> RestStats {
        let c = &self.counters;
        let get = |a: &AtomicU64| a.load(Ordering::Relaxed);
        RestStats {
            requests: get(&c.requests),
            success: get(&c.success),
            client_errors: get(&c.client_errors),
            server_errors: get(&c.server_errors),
            rate_limited: get(&c.rate_limited),
            global_rate_limited: get(&c.global_rate_limited),
            shared_rate_limited: get(&c.shared_rate_limited),
            transport_errors: get(&c.transport_errors),
            halted: get(&c.halted),
            invalid_window: self.guard.counts(),
            invalid_limit: self.config.invalid.limit,
            buckets: self.buckets.len(),
            token_rejected: self.token_rejected.load(Ordering::Relaxed),
        }
    }

    #[must_use]
    pub fn guard_state(&self) -> GuardState {
        self.guard.state()
    }

    pub fn sweep(&self) -> usize {
        self.buckets.sweep()
    }

    fn preflight(&self, req: &RestRequest) -> Result<(), RestError> {
        if req.authenticated && self.token_rejected.load(Ordering::Relaxed) {
            return Err(RestError::TokenRejected);
        }
        if let Some(id) = req.route.webhook_id
            && self.dead_webhooks.lock().contains(&id)
        {
            return Err(RestError::DeadWebhook(id));
        }
        if let GuardState::Halt(wait) = self.guard.state() {
            self.counters.halted.fetch_add(1, Ordering::Relaxed);
            return Err(RestError::Halted(wait));
        }
        Ok(())
    }

    fn build(&self, req: &RestRequest) -> Result<reqwest::RequestBuilder, RestError> {
        let url = format!("{}{}", self.base_url, req.route.path);
        let mut b = self.http.request(req.route.method.clone(), url);
        if !req.query.is_empty() {
            b = b.query(&req.query);
        }
        if req.authenticated {
            b = b.header(AUTHORIZATION, self.auth.clone());
        }
        if let Some(reason) = &req.reason {
            let encoded = encode_reason(reason);
            let value = HeaderValue::from_str(&encoded).map_err(|_| RestError::Config("invalid audit log reason".into()))?;
            b = b.header("x-audit-log-reason", value);
        }
        if req.files.is_empty() {
            if let Some(json) = &req.json {
                b = b.header(CONTENT_TYPE, "application/json").body(json.clone());
            }
        } else {
            let mut form = Form::new();
            if let Some(json) = &req.json {
                let part = Part::stream(json.clone()).mime_str("application/json").map_err(|e| RestError::Config(e.to_string()))?;
                form = form.part("payload_json", part);
            }
            for (i, file) in req.files.iter().enumerate() {
                let mut part = Part::stream(file.data.clone()).file_name(file.filename.clone());
                if let Some(ct) = &file.content_type {
                    part = part.mime_str(ct).map_err(|e| RestError::Config(e.to_string()))?;
                }
                form = form.part(format!("files[{i}]"), part);
            }
            b = b.multipart(form);
        }
        Ok(b)
    }

    pub async fn execute(&self, req: RestRequest) -> Result<RestResponse, RestError> {
        let mut attempt = 0;
        loop {
            self.preflight(&req)?;
            if !req.route.exempt_from_global() {
                self.global.acquire().await;
            }
            let ticket = self.buckets.acquire(&req.route).await;
            let builder = self.build(&req)?;
            self.counters.requests.fetch_add(1, Ordering::Relaxed);

            let response = match builder.send().await {
                Ok(r) => r,
                Err(e) => {
                    drop(ticket);
                    self.counters.transport_errors.fetch_add(1, Ordering::Relaxed);
                    if attempt < self.config.max_retries && (e.is_connect() || e.is_timeout()) {
                        attempt += 1;
                        tokio::time::sleep(backoff(attempt)).await;
                        continue;
                    }
                    return Err(RestError::Transport(e.to_string()));
                }
            };

            let status = response.status().as_u16();
            let headers = BucketHeaders::parse(response.headers());
            let retry_header = response.headers().get(RETRY_AFTER).and_then(|v| v.to_str().ok()).and_then(parse_seconds);
            let body = response.bytes().await.map_err(|e| RestError::Transport(e.to_string()))?;
            self.buckets.update(&req.route, ticket, &headers).await;

            if let Some(kind) = InvalidKind::classify(status, headers.scope.as_deref()) {
                self.guard.record(kind);
            }
            if status == 429 && headers.scope.as_deref() == Some("shared") {
                self.counters.shared_rate_limited.fetch_add(1, Ordering::Relaxed);
            }

            match status {
                200..=299 => {
                    self.counters.success.fetch_add(1, Ordering::Relaxed);
                    return Ok(RestResponse { status, body, retry_after: None });
                }
                429 => {
                    self.counters.rate_limited.fetch_add(1, Ordering::Relaxed);
                    let parsed: Option<RateLimitBody> = serde_json::from_slice(&body).ok();
                    let retry_after = parsed
                        .as_ref()
                        .and_then(|b| b.retry_after)
                        .and_then(|s| parse_seconds(&s.to_string()))
                        .or(retry_header)
                        .or(headers.reset_after)
                        .unwrap_or(Duration::from_secs(1));
                    let global = headers.global || parsed.is_some_and(|b| b.global);
                    if global {
                        self.counters.global_rate_limited.fetch_add(1, Ordering::Relaxed);
                        self.global.block(retry_after);
                    } else {
                        self.buckets.block(&req.route, retry_after).await;
                    }
                    tracing::warn!(route = %req.route.route_key(), ?retry_after, global, scope = ?headers.scope, "rate limited");
                    if attempt < self.config.max_retries {
                        attempt += 1;
                        continue;
                    }
                    return Ok(RestResponse { status, body, retry_after: Some(retry_after) });
                }
                401 => {
                    self.counters.client_errors.fetch_add(1, Ordering::Relaxed);
                    if req.authenticated && self.config.halt_on_unauthorized {
                        tracing::error!("Discord rejected the bot token; disabling authenticated requests");
                        self.token_rejected.store(true, Ordering::Relaxed);
                    }
                    return Ok(RestResponse { status, body, retry_after: None });
                }
                404 if req.route.webhook_id.is_some() => {
                    self.counters.client_errors.fetch_add(1, Ordering::Relaxed);
                    let mut dead = self.dead_webhooks.lock();
                    if dead.len() >= MAX_DEAD_WEBHOOKS {
                        dead.clear();
                    }
                    dead.extend(req.route.webhook_id);
                    return Ok(RestResponse { status, body, retry_after: None });
                }
                500 | 502 | 503 | 504 if attempt < self.config.max_retries => {
                    self.counters.server_errors.fetch_add(1, Ordering::Relaxed);
                    attempt += 1;
                    tokio::time::sleep(backoff(attempt)).await;
                }
                _ => {
                    let counter = if status >= 500 { &self.counters.server_errors } else { &self.counters.client_errors };
                    counter.fetch_add(1, Ordering::Relaxed);
                    return Ok(RestResponse { status, body, retry_after: None });
                }
            }
        }
    }
}

fn backoff(attempt: u32) -> Duration {
    Duration::from_millis(500 * 2u64.pow(attempt.min(5)))
}

fn validate_base_url(raw: &str) -> Result<String, RestError> {
    let url = url::Url::parse(raw).map_err(|e| RestError::Config(format!("base_url: {e}")))?;
    let loopback = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    match url.scheme() {
        "https" => {}
        "http" if loopback => {}
        _ => return Err(RestError::Config("base_url must use https (plain http is only accepted for loopback)".into())),
    }
    if url.query().is_some() || url.fragment().is_some() || !url.username().is_empty() || url.password().is_some() {
        return Err(RestError::Config("base_url must not contain credentials, a query or a fragment".into()));
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

/// Discord expects the audit log reason URL-encoded; this also keeps CR/LF out of the header.
fn encode_reason(reason: &str) -> String {
    use std::fmt::Write as _;
    let mut end = reason.len().min(MAX_REASON_LEN);
    while !reason.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = String::with_capacity(end * 3);
    for b in reason[..end].bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base_url_must_be_https_unless_loopback() {
        assert!(validate_base_url("https://discord.com/api/v10/").is_ok());
        assert!(validate_base_url("http://127.0.0.1:8080/api").is_ok());
        assert!(validate_base_url("http://discord.com/api").is_err());
        assert!(validate_base_url("https://user:pw@discord.com/api").is_err());
        assert!(validate_base_url("ftp://discord.com").is_err());
    }

    #[test]
    fn reason_is_encoded_and_truncated() {
        assert_eq!(encode_reason("spam\r\nX-Evil: 1"), "spam%0D%0AX-Evil%3A%201");
        assert_eq!(encode_reason(&"é".repeat(400)).len(), 256 * 6);
    }

    #[test]
    fn config_debug_hides_token() {
        let cfg = RestConfig::new("secret-token");
        assert!(!format!("{cfg:?}").contains("secret-token"));
    }

    #[test]
    fn rejects_bad_tokens() {
        assert!(RestClient::new(RestConfig::new("")).is_err());
        assert!(RestClient::new(RestConfig::new("abc\ndef")).is_err());
    }
}
