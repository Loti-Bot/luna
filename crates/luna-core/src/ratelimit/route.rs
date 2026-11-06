//! Route templates, path parameter encoding and bucket keys.
//!
//! Templates come from library code (`/channels/{channel_id}/messages`); parameter values
//! can come from end users (emoji names, search strings), so each value is percent-encoded
//! and dot segments are rejected outright. Without that, a value like `..` would be
//! normalised by the URL parser and send the bot's token to a different endpoint.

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
            || template.split('/').any(|s| s == "." || s == "..")
        {
            return Err(RouteError::Template(template.to_owned()));
        }

        let mut used = vec![false; params.len()];
        let mut path = String::with_capacity(template.len() + 32);
        let mut rest = template;
        while let Some(open) = rest.find('{') {
            path.push_str(&rest[..open]);
            let close = rest[open..].find('}').ok_or_else(|| RouteError::Template(template.to_owned()))? + open;
            let name = &rest[open + 1..close];
            let idx =
                params.iter().position(|(k, _)| *k == name).ok_or_else(|| RouteError::MissingParam(name.to_owned()))?;
            used[idx] = true;
            let value = params[idx].1;
            if value.is_empty() || value == "." || value == ".." {
                return Err(RouteError::InvalidValue(name.to_owned()));
            }
            encode_segment(value, &mut path);
            rest = &rest[close + 1..];
        }
        path.push_str(rest);
        if let Some(unused) = used.iter().position(|u| !u) {
            return Err(RouteError::UnusedParam(params[unused].0.to_owned()));
        }

        let mut major = String::new();
        for name in MAJOR_PARAMS {
            if let Some((_, v)) = params.iter().find(|(k, _)| k == name) {
                let _ = write!(major, "{name}={v};");
            }
        }
        let webhook_id = template
            .starts_with("/webhooks/{webhook_id}")
            .then(|| params.iter().find(|(k, _)| *k == "webhook_id").and_then(|(_, v)| v.parse().ok()))
            .flatten();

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

fn encode_segment(value: &str, out: &mut String) {
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_and_encodes_params() {
        let r = Route::new(
            "put",
            "/channels/{channel_id}/messages/{message_id}/reactions/{emoji}/@me",
            &[("channel_id", "1"), ("message_id", "2"), ("emoji", "name:3/x")],
        )
        .unwrap();
        assert_eq!(r.path, "/channels/1/messages/2/reactions/name%3A3%2Fx/@me");
        assert_eq!(r.major(), "channel_id=1;");
        assert_eq!(r.route_key(), "PUT /channels/{channel_id}/messages/{message_id}/reactions/{emoji}/@me");
    }

    #[test]
    fn rejects_dot_segments_and_bad_templates() {
        let t = "/channels/{channel_id}/messages/{message_id}";
        assert_eq!(
            Route::new("GET", t, &[("channel_id", "1"), ("message_id", "..")]).unwrap_err(),
            RouteError::InvalidValue("message_id".into())
        );
        assert!(Route::new("GET", "/a/../b", &[]).is_err());
        assert!(Route::new("GET", "/a?x=1", &[]).is_err());
        assert!(Route::new("GET", "a", &[]).is_err());
        assert!(Route::new("TRACE", "/a", &[]).is_err());
    }

    #[test]
    fn dots_inside_values_are_encoded() {
        let r = Route::new("GET", "/x/{v}", &[("v", "a.b")]).unwrap();
        assert_eq!(r.path, "/x/a%2Eb");
    }

    #[test]
    fn missing_and_unused_params() {
        assert_eq!(Route::new("GET", "/x/{v}", &[]).unwrap_err(), RouteError::MissingParam("v".into()));
        assert_eq!(Route::new("GET", "/x", &[("v", "1")]).unwrap_err(), RouteError::UnusedParam("v".into()));
    }

    #[test]
    fn interaction_routes_skip_global_limit() {
        let r = Route::new(
            "POST",
            "/interactions/{interaction_id}/{interaction_token}/callback",
            &[("interaction_id", "1"), ("interaction_token", "t")],
        )
        .unwrap();
        assert!(r.exempt_from_global());
        let w = Route::new(
            "POST",
            "/webhooks/{webhook_id}/{webhook_token}",
            &[("webhook_id", "9"), ("webhook_token", "t")],
        )
        .unwrap();
        assert!(!w.exempt_from_global());
        assert_eq!(w.webhook_id, Some(9));
    }
}
