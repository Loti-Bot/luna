//! Route templates, path parameter encoding and bucket keys.

use std::fmt::Write as _;

use reqwest::Method;

/// Parameters that partition a route's bucket. See "major parameters" in Discord's docs.
const MAJOR_PARAMS: &[&str] = &["channel_id", "guild_id", "webhook_id", "webhook_token", "interaction_token"];

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum RouteError {
    #[error("unsupported HTTP method {0:?}")]
    Method(String),
    #[error("route template {0:?} must start with '/' and contain no query, fragment or dot segment")]
    Template(String),
    #[error("route template references {{{0}}} but no value was given")]
    MissingParam(String),
    #[error("parameter {0:?} is not used by the route template")]
    UnusedParam(String),
    #[error("parameter {0:?} is empty or a dot segment")]
    InvalidValue(String),
}

#[derive(Debug, Clone)]
pub struct Route {
    pub method: Method,
    pub template: Box<str>,
    pub path: String,
    /// `METHOD template`, built once because every bucket lookup reads it.
    key: Box<str>,
    major: String,
    /// Set for `/webhooks/{webhook_id}/...` routes, used to stop retrying deleted webhooks.
    pub webhook_id: Option<u64>,
}

impl Route {
    pub fn new(method: &str, template: &str, params: &[(&str, &str)]) -> Result<Self, RouteError> {
        let method = match method.to_ascii_uppercase().as_str() {
            "GET" => Method::GET,
            "POST" => Method::POST,
            "PUT" => Method::PUT,
            "PATCH" => Method::PATCH,
            "DELETE" => Method::DELETE,
            _ => return Err(RouteError::Method(method.to_owned())),
        };
        if !template.starts_with('/')
            || template.contains(['?', '#', '\\'])
            || template.split('/').any(|segment| segment == "." || segment == "..")
        {
            return Err(RouteError::Template(template.to_owned()));
        }

        let path = fill_template(template, params)?;
        let major = major_key(params);
        let webhook_id = if template.starts_with("/webhooks/{webhook_id}") {
            param_value(params, "webhook_id").and_then(|id| id.parse().ok())
        } else {
            None
        };
        let key = format!("{method} {template}").into_boxed_str();

        Ok(Self { method, template: template.into(), path, key, major, webhook_id })
    }

    /// Key used before Discord has told us the bucket hash for this route.
    #[must_use]
    pub fn route_key(&self) -> &str {
        &self.key
    }

    #[must_use]
    pub fn major(&self) -> &str {
        &self.major
    }

    /// Gives requests sent with another token their own buckets. `owner` should be a digest,
    /// never the token: bucket keys show up in debug output.
    pub fn partition(&mut self, owner: &str) {
        let _ = write!(self.major, "token={owner};");
    }

    /// Interaction callbacks and follow-ups are not bound by the global rate limit.
    #[must_use]
    pub fn exempt_from_global(&self) -> bool {
        self.template.starts_with("/interactions/")
            || self.template.starts_with("/webhooks/{application_id}/{interaction_token}")
    }
}

fn param_value<'a>(params: &[(&str, &'a str)], name: &str) -> Option<&'a str> {
    params.iter().find(|(param_name, _)| *param_name == name).map(|(_, value)| *value)
}

fn major_key(params: &[(&str, &str)]) -> String {
    let mut major = String::new();

    for name in MAJOR_PARAMS {
        if let Some(value) = param_value(params, name) {
            let _ = write!(major, "{name}={value};");
        }
    }

    major
}

/// Values can come from end users (emoji names, search strings). The URL parser would normalise a
/// value like `..` and send the bot's token to a different endpoint, so dot segments are rejected.
fn fill_template(template: &str, params: &[(&str, &str)]) -> Result<String, RouteError> {
    let mut is_used = vec![false; params.len()];
    let mut path = String::with_capacity(template.len() + 32);
    let mut rest = template;

    while let Some(open) = rest.find('{') {
        path.push_str(&rest[..open]);

        let close = rest[open..].find('}').ok_or_else(|| RouteError::Template(template.to_owned()))? + open;
        let name = &rest[open + 1..close];
        let param_index = params
            .iter()
            .position(|(param_name, _)| *param_name == name)
            .ok_or_else(|| RouteError::MissingParam(name.to_owned()))?;
        is_used[param_index] = true;

        let value = params[param_index].1;
        if value.is_empty() || value == "." || value == ".." {
            return Err(RouteError::InvalidValue(name.to_owned()));
        }

        encode_segment(value, &mut path);
        rest = &rest[close + 1..];
    }
    path.push_str(rest);

    if let Some(unused_index) = is_used.iter().position(|used| !used) {
        return Err(RouteError::UnusedParam(params[unused_index].0.to_owned()));
    }

    Ok(path)
}

fn encode_segment(value: &str, path: &mut String) {
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'~') {
            path.push(char::from(byte));
        } else {
            let _ = write!(path, "%{byte:02X}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_and_encodes_params() {
        let route = Route::new(
            "put",
            "/channels/{channel_id}/messages/{message_id}/reactions/{emoji}/@me",
            &[("channel_id", "1"), ("message_id", "2"), ("emoji", "name:3/x")],
        )
        .unwrap();
        assert_eq!(route.path, "/channels/1/messages/2/reactions/name%3A3%2Fx/@me");
        assert_eq!(route.major(), "channel_id=1;");
        assert_eq!(route.route_key(), "PUT /channels/{channel_id}/messages/{message_id}/reactions/{emoji}/@me");
    }

    #[test]
    fn rejects_dot_segments_and_bad_templates() {
        let template = "/channels/{channel_id}/messages/{message_id}";
        assert_eq!(
            Route::new("GET", template, &[("channel_id", "1"), ("message_id", "..")]).unwrap_err(),
            RouteError::InvalidValue("message_id".into())
        );
        assert!(Route::new("GET", "/a/../b", &[]).is_err());
        assert!(Route::new("GET", "/a?x=1", &[]).is_err());
        assert!(Route::new("GET", "a", &[]).is_err());
        assert!(Route::new("TRACE", "/a", &[]).is_err());
    }

    #[test]
    fn dots_inside_values_are_encoded() {
        let route = Route::new("GET", "/x/{v}", &[("v", "a.b")]).unwrap();
        assert_eq!(route.path, "/x/a%2Eb");
    }

    #[test]
    fn missing_and_unused_params() {
        assert_eq!(Route::new("GET", "/x/{v}", &[]).unwrap_err(), RouteError::MissingParam("v".into()));
        assert_eq!(Route::new("GET", "/x", &[("v", "1")]).unwrap_err(), RouteError::UnusedParam("v".into()));
    }

    #[test]
    fn interaction_routes_skip_global_limit() {
        let route = Route::new(
            "POST",
            "/interactions/{interaction_id}/{interaction_token}/callback",
            &[("interaction_id", "1"), ("interaction_token", "t")],
        )
        .unwrap();
        assert!(route.exempt_from_global());
        let webhook = Route::new(
            "POST",
            "/webhooks/{webhook_id}/{webhook_token}",
            &[("webhook_id", "9"), ("webhook_token", "t")],
        )
        .unwrap();
        assert!(!webhook.exempt_from_global());
        assert_eq!(webhook.webhook_id, Some(9));
    }
}
