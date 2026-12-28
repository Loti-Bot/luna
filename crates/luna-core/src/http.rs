//! REST client that enforces every Discord limit before a request leaves the process.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue, RETRY_AFTER, USER_AGENT};
use reqwest::multipart::{Form, Part};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::ratelimit::bucket::{parse_seconds, seconds};
use crate::ratelimit::{
    BucketHeaders, Buckets, GlobalLimiter, GlobalStats, GuardState, InvalidKind, InvalidRequestConfig,
    InvalidRequestGuard, InvalidSnapshot, Lane, Route, RouteError,
};

pub const DEFAULT_BASE_URL: &str = "https://discord.com/api/v10";

#[derive(Clone)]
pub struct RestConfig {
    pub token: String,
    pub base_url: String,
    pub user_agent: String,
    pub global_per_second: u32,
    pub invalid: InvalidRequestConfig,
    pub max_retries: u32,
    pub timeout: Duration,
    /// A rejected token fails every request, and each failure counts toward the invalid request ban.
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
    /// Multipart field name: `files[0]` for message attachments, `file` for stickers.
    pub field: String,
    pub filename: String,
    pub content_type: Option<String>,
    pub data: Bytes,
}

#[derive(Debug, Clone, Default)]
pub enum Auth {
    #[default]
    Bot,
    /// No `Authorization` header. Webhook and interaction routes carry their token in the path.
    None,
    /// A user's `OAuth2` access token, marked sensitive so `Debug` hides it.
    Bearer(HeaderValue),
}

#[derive(Debug, Clone)]
pub struct RestRequest {
    pub route: Route,
    pub query: Vec<(String, String)>,
    pub json: Option<Bytes>,
    /// Plain multipart fields, sent next to `files` (and `payload_json` when `json` is set).
    pub form: Vec<(String, String)>,
    pub files: Vec<Attachment>,
    pub reason: Option<String>,
    pub auth: Auth,
    pub lane: Lane,
    /// Private so that [`RestRequest::with_header`] checks every name.
    headers: Vec<(HeaderName, HeaderValue)>,
}

impl RestRequest {
    #[must_use]
    pub fn new(route: Route) -> Self {
        Self {
            route,
            query: Vec::new(),
            json: None,
            form: Vec::new(),
            files: Vec::new(),
            reason: None,
            auth: Auth::Bot,
            lane: Lane::Normal,
            headers: Vec::new(),
        }
    }

    /// Adds a custom header, such as the `X-GitHub-Event` a GitHub-compatible webhook reads.
    ///
    /// Only `x-` names are accepted, so a caller cannot replace `Authorization`, `Host` or the
    /// body framing. The audit log reason has its own encoded field.
    pub fn with_header(mut self, name: &str, value: &str) -> Result<Self, RestError> {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| RestError::Config(format!("invalid header name {name:?}")))?;
        if !name.as_str().starts_with("x-") || name.as_str() == "x-audit-log-reason" {
            return Err(RestError::Config(format!("header {name} cannot be set on a request")));
        }
        let value =
            HeaderValue::from_str(value).map_err(|_| RestError::Config(format!("invalid value for header {name}")))?;

        self.headers.push((name, value));
        Ok(self)
    }

    /// Sends the request with a user's `OAuth2` access token instead of the bot token.
    ///
    /// Discord rate limits each token separately, so the route's buckets are partitioned by a
    /// digest of the token, which keeps the token itself out of the bucket keys.
    pub fn with_bearer(mut self, token: &str) -> Result<Self, RestError> {
        let token = token.trim();
        let token = token.strip_prefix("Bearer ").unwrap_or(token);
        if token.is_empty() {
            return Err(RestError::Config("bearer token is empty".into()));
        }

        let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| RestError::Config("bearer token contains characters that are not valid in a header".into()))?;
        value.set_sensitive(true);

        let digest = Sha256::digest(token.as_bytes());
        let owner = digest[..8].iter().fold(String::with_capacity(16), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        });

        self.route.partition(&owner);
        self.auth = Auth::Bearer(value);
        Ok(self)
    }
}

#[derive(Debug, Clone)]
pub struct RestResponse {
    pub status: u16,
    pub body: Bytes,
    pub retry_after: Option<Duration>,
    /// `x-request-id`, or Cloudflare's `cf-ray` when Discord does not send one.
    pub request_id: Option<String>,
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
    pub global: GlobalStats,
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
            // One HTTP/2 connection carries every request. Idle pings save a quiet bot a new
            // handshake and expose a dead connection before requests queue behind it.
            .pool_idle_timeout(Duration::from_secs(300))
            .http2_keep_alive_interval(Duration::from_secs(30))
            .http2_keep_alive_timeout(Duration::from_secs(10))
            .http2_keep_alive_while_idle(true)
            .tcp_nodelay(true)
            .build()
            .map_err(|error| RestError::Config(error.to_string()))?;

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
        let counters = &self.counters;
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);

        RestStats {
            requests: load(&counters.requests),
            success: load(&counters.success),
            client_errors: load(&counters.client_errors),
            server_errors: load(&counters.server_errors),
            rate_limited: load(&counters.rate_limited),
            global_rate_limited: load(&counters.global_rate_limited),
            shared_rate_limited: load(&counters.shared_rate_limited),
            transport_errors: load(&counters.transport_errors),
            halted: load(&counters.halted),
            invalid_window: self.guard.counts(),
            invalid_limit: self.config.invalid.limit,
            buckets: self.buckets.len(),
            token_rejected: self.token_rejected.load(Ordering::Relaxed),
            global: self.global.stats(),
        }
    }

    /// Moves this client's share of the global limit, for processes that split one token's budget.
    pub fn set_global_per_second(&self, per_second: u32) {
        self.global.set_per_second(per_second);
    }

    #[must_use]
    pub fn guard_state(&self) -> GuardState {
        self.guard.state()
    }

    pub fn sweep(&self) -> usize {
        self.buckets.sweep()
    }

    fn preflight(&self, req: &RestRequest) -> Result<(), RestError> {
        if matches!(req.auth, Auth::Bot) && self.token_rejected.load(Ordering::Relaxed) {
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
        let mut builder = self.http.request(req.route.method.clone(), url);

        if !req.query.is_empty() {
            builder = builder.query(&req.query);
        }

        match &req.auth {
            Auth::Bot => builder = builder.header(AUTHORIZATION, self.auth.clone()),
            Auth::Bearer(value) => builder = builder.header(AUTHORIZATION, value.clone()),
            Auth::None => {}
        }

        if let Some(reason) = &req.reason {
            let encoded = encode_reason(reason);
            let value =
                HeaderValue::from_str(&encoded).map_err(|_| RestError::Config("invalid audit log reason".into()))?;
            builder = builder.header("x-audit-log-reason", value);
        }

        for (name, value) in &req.headers {
            builder = builder.header(name.clone(), value.clone());
        }

        if !req.files.is_empty() || !req.form.is_empty() {
            return Ok(builder.multipart(multipart_form(req)?));
        }

        if let Some(json) = &req.json {
            builder = builder.header(CONTENT_TYPE, "application/json").body(json.clone());
        }

        Ok(builder)
    }

    pub async fn execute(&self, req: RestRequest) -> Result<RestResponse, RestError> {
        let mut attempt = 0;

        loop {
            self.preflight(&req)?;
            if !req.route.exempt_from_global() {
                self.global.acquire(req.lane).await;
            }
            let ticket = self.buckets.acquire(&req.route).await;
            let builder = self.build(&req)?;
            self.counters.requests.fetch_add(1, Ordering::Relaxed);

            let response = match builder.send().await {
                Ok(response) => response,
                Err(error) => {
                    // Released before the backoff, so a queued request can go ahead meanwhile.
                    drop(ticket);
                    self.counters.transport_errors.fetch_add(1, Ordering::Relaxed);

                    if attempt < self.config.max_retries && (error.is_connect() || error.is_timeout()) {
                        attempt += 1;
                        tokio::time::sleep(backoff(attempt)).await;
                        continue;
                    }
                    return Err(transport_error(&error));
                }
            };

            let status = response.status().as_u16();
            let headers = BucketHeaders::parse(response.headers());
            let retry_header = header_text(response.headers(), RETRY_AFTER.as_str()).and_then(parse_seconds);
            let request_id = ["x-request-id", "cf-ray"]
                .into_iter()
                .find_map(|name| header_text(response.headers(), name).map(str::to_owned));
            let body = response.bytes().await.map_err(|error| transport_error(&error))?;

            self.buckets.update(&req.route, ticket, &headers);
            if let Some(kind) = InvalidKind::classify(status, headers.scope.as_deref()) {
                self.guard.record(kind);
            }

            let mut retry_after = None;
            match status {
                200..=299 => {
                    self.counters.success.fetch_add(1, Ordering::Relaxed);
                }
                429 => {
                    let delay = self.apply_rate_limit(&req.route, &headers, retry_header, &body);
                    if attempt < self.config.max_retries {
                        attempt += 1;
                        continue;
                    }
                    retry_after = Some(delay);
                }
                500 | 502 | 503 | 504 if attempt < self.config.max_retries => {
                    self.counters.server_errors.fetch_add(1, Ordering::Relaxed);
                    attempt += 1;
                    tokio::time::sleep(backoff(attempt)).await;
                    continue;
                }
                500.. => {
                    self.counters.server_errors.fetch_add(1, Ordering::Relaxed);
                }
                _ => {
                    self.counters.client_errors.fetch_add(1, Ordering::Relaxed);
                    self.note_rejection(&req, status);
                }
            }

            return Ok(RestResponse { status, body, retry_after, request_id });
        }
    }

    /// Records a 429 and holds back the requests it covers. Returns how long they wait.
    fn apply_rate_limit(
        &self,
        route: &Route,
        headers: &BucketHeaders,
        retry_header: Option<Duration>,
        body: &[u8],
    ) -> Duration {
        self.counters.rate_limited.fetch_add(1, Ordering::Relaxed);
        if headers.scope.as_deref() == Some("shared") {
            self.counters.shared_rate_limited.fetch_add(1, Ordering::Relaxed);
        }

        let limit: Option<RateLimitBody> = serde_json::from_slice(body).ok();
        let retry_after = limit
            .as_ref()
            .and_then(|limit| limit.retry_after)
            .and_then(seconds)
            .or(retry_header)
            .or(headers.reset_after)
            .unwrap_or(Duration::from_secs(1));

        let global = headers.global || limit.is_some_and(|limit| limit.global);
        if global {
            self.counters.global_rate_limited.fetch_add(1, Ordering::Relaxed);
            self.global.block(retry_after);
        } else {
            self.buckets.block(route, retry_after);
        }

        tracing::warn!(route = %route.route_key(), ?retry_after, global, scope = ?headers.scope, "rate limited");
        retry_after
    }

    /// Remembers a rejected bot token or a deleted webhook, so [`Self::preflight`] refuses it.
    fn note_rejection(&self, req: &RestRequest, status: u16) {
        // A rejected OAuth2 token is that user's problem; only the bot token halts.
        if status == 401 && matches!(req.auth, Auth::Bot) && self.config.halt_on_unauthorized {
            tracing::error!("Discord rejected the bot token; disabling authenticated requests");
            self.token_rejected.store(true, Ordering::Relaxed);
        }

        if status == 404
            && let Some(webhook_id) = req.route.webhook_id
        {
            let mut dead_webhooks = self.dead_webhooks.lock();
            if dead_webhooks.len() >= 10_000 {
                dead_webhooks.clear();
            }
            dead_webhooks.insert(webhook_id);
        }
    }
}

fn header_text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

fn multipart_form(req: &RestRequest) -> Result<Form, RestError> {
    let mut form = Form::new();

    if let Some(json) = &req.json {
        let part = Part::stream(json.clone())
            .mime_str("application/json")
            .map_err(|error| RestError::Config(error.to_string()))?;
        form = form.part("payload_json", part);
    }

    for (name, value) in &req.form {
        form = form.text(name.clone(), value.clone());
    }

    for file in &req.files {
        let mut part = Part::stream(file.data.clone()).file_name(file.filename.clone());
        if let Some(content_type) = &file.content_type {
            part = part.mime_str(content_type).map_err(|error| RestError::Config(error.to_string()))?;
        }
        form = form.part(file.field.clone(), part);
    }

    Ok(form)
}

/// reqwest's own message is only "error sending request for url (...)"; the cause (refused,
/// reset, closed before the response, TLS) is in the source chain.
fn transport_error(error: &reqwest::Error) -> RestError {
    let mut message = error.to_string();
    let mut source = std::error::Error::source(error);

    while let Some(cause) = source {
        let _ = write!(message, ": {cause}");
        source = cause.source();
    }

    RestError::Transport(message)
}

fn backoff(attempt: u32) -> Duration {
    Duration::from_millis(500 * 2u64.pow(attempt.min(5)))
}

fn validate_base_url(raw: &str) -> Result<String, RestError> {
    let url = url::Url::parse(raw).map_err(|error| RestError::Config(format!("base_url: {error}")))?;
    let is_loopback = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    let is_allowed_scheme = url.scheme() == "https" || (url.scheme() == "http" && is_loopback);

    if !is_allowed_scheme {
        return Err(RestError::Config("base_url must use https (plain http is only accepted for loopback)".into()));
    }
    if url.query().is_some() || url.fragment().is_some() || !url.username().is_empty() || url.password().is_some() {
        return Err(RestError::Config("base_url must not contain credentials, a query or a fragment".into()));
    }

    Ok(url.as_str().trim_end_matches('/').to_owned())
}

/// Discord expects the audit log reason URL-encoded; this also keeps CR/LF out of the header.
fn encode_reason(reason: &str) -> String {
    let mut end = reason.len().min(512);
    while !reason.is_char_boundary(end) {
        end -= 1;
    }

    let mut encoded = String::with_capacity(end * 3);
    for byte in reason[..end].bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(byte));
        } else {
            let _ = write!(encoded, "%{byte:02X}");
        }
    }

    encoded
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
        let config = RestConfig::new("secret-token");
        assert!(!format!("{config:?}").contains("secret-token"));
    }

    #[test]
    fn bearer_requests_get_their_own_buckets_and_hide_the_token() {
        let route = || Route::new("GET", "/users/@me/connections", &[]).unwrap();
        let alice = RestRequest::new(route()).with_bearer("alice-token").unwrap();
        let bob = RestRequest::new(route()).with_bearer("Bearer bob-token").unwrap();
        let bot = RestRequest::new(route());
        assert_ne!(alice.route.major(), bob.route.major());
        assert_ne!(alice.route.major(), bot.route.major());
        assert!(!alice.route.major().contains("alice-token"));
        assert!(!format!("{alice:?}").contains("alice-token"));
        assert!(RestRequest::new(route()).with_bearer(" ").is_err());
        assert!(RestRequest::new(route()).with_bearer("a\nb").is_err());
    }

    #[test]
    fn custom_headers_are_limited_to_x_names() {
        let req = || RestRequest::new(Route::new("POST", "/x", &[]).unwrap());
        assert!(req().with_header("X-GitHub-Event", "push").is_ok());
        assert!(req().with_header("Authorization", "Bot other").is_err());
        assert!(req().with_header("host", "evil.example").is_err());
        assert!(req().with_header("x-audit-log-reason", "unencoded").is_err());
        assert!(req().with_header("x-github-event", "push\r\nAuthorization: x").is_err());
    }

    /// Run with `cargo test -p luna-core -- --ignored negotiates_http2`.
    #[tokio::test]
    #[ignore = "needs network access to discord.com"]
    async fn negotiates_http2_with_discord() {
        let client = RestClient::new(RestConfig::new("unused")).unwrap();
        let response = client.http.get(format!("{}/gateway", client.base_url)).send().await.unwrap();
        assert_eq!(response.version(), reqwest::Version::HTTP_2);
    }

    #[test]
    fn rejects_bad_tokens() {
        assert!(RestClient::new(RestConfig::new("")).is_err());
        assert!(RestClient::new(RestConfig::new("abc\ndef")).is_err());
    }
}
