//! Decides which dispatches reach Python. Every dispatch still updates the cache.

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use parking_lot::RwLock;
use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::value::RawValue;

const MESSAGE_CREATE: &str = "MESSAGE_CREATE";

/// Drops `MESSAGE_CREATE` events that could never run a prefix command, so Python does not
/// decode and discard them. It must accept everything the Python command path accepts: a
/// false positive costs one decode, a false negative loses a command.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MessageRule {
    /// The bot's command prefixes. `None` when Python resolves prefixes per message, in which
    /// case only bot, webhook and empty messages are dropped.
    pub prefixes: Option<Vec<Box<str>>>,
    /// Also accept messages starting with a mention of the bot.
    pub mention: bool,
}

#[derive(Deserialize)]
struct MessageHead<'a> {
    #[serde(borrow, default)]
    content: Option<Cow<'a, str>>,
    #[serde(default)]
    author: Option<Author>,
    #[serde(default)]
    webhook_id: Option<IgnoredAny>,
}

#[derive(Deserialize)]
struct Author {
    #[serde(default)]
    bot: bool,
}

impl MessageRule {
    /// `self_id` is the bot's user id, or 0 before READY, when any leading mention passes.
    #[must_use]
    pub fn accepts(&self, data: &RawValue, self_id: u64) -> bool {
        // An undecodable message is forwarded so Python reports it.
        let Ok(message) = serde_json::from_str::<MessageHead<'_>>(data.get()) else { return true };
        if message.author.is_some_and(|author| author.bot) || message.webhook_id.is_some() {
            return false;
        }

        let content = message.content.as_deref().unwrap_or("");
        if content.is_empty() {
            return false;
        }

        let Some(prefixes) = &self.prefixes else { return true };
        prefixes.iter().any(|prefix| !prefix.is_empty() && content.starts_with(&**prefix))
            || (self.mention && mentions(content, self_id))
    }
}

/// Matches the `<@id> ` and `<@!id> ` prefixes `Bot.get_prefixes` adds.
fn mentions(content: &str, self_id: u64) -> bool {
    let Some(rest) = content.strip_prefix("<@") else { return false };
    if self_id == 0 {
        return true;
    }

    let rest = rest.strip_prefix('!').unwrap_or(rest);
    let Some((id, tail)) = rest.split_once('>') else { return false };
    tail.starts_with(' ') && id.parse::<u64>() == Ok(self_id)
}

#[derive(Debug)]
pub struct EventFilter {
    names: RwLock<Option<HashSet<Box<str>>>>,
    dispatch: AtomicBool,
    messages: RwLock<Option<MessageRule>>,
    self_id: AtomicU64,
}

impl Default for EventFilter {
    fn default() -> Self {
        Self {
            names: RwLock::new(None),
            dispatch: AtomicBool::new(true),
            messages: RwLock::new(None),
            self_id: AtomicU64::new(0),
        }
    }
}

impl EventFilter {
    pub fn set_names(&self, names: Option<HashSet<Box<str>>>) {
        *self.names.write() = names;
    }

    /// `None` forwards every `MESSAGE_CREATE`, which listeners need.
    pub fn set_message_rule(&self, rule: Option<MessageRule>) {
        *self.messages.write() = rule;
    }

    pub fn set_self_id(&self, id: u64) {
        self.self_id.store(id, Ordering::Relaxed);
    }

    /// While disabled, shards keep the cache current but deliver nothing. Used to warm up a
    /// new generation of shards before it takes over from the old one.
    pub fn set_dispatch(&self, enabled: bool) {
        self.dispatch.store(enabled, Ordering::Release);
    }

    #[must_use]
    pub fn dispatch_enabled(&self) -> bool {
        self.dispatch.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn forwards(&self, name: &str, data: &RawValue) -> bool {
        if !self.dispatch_enabled() || !self.names.read().as_ref().is_none_or(|names| names.contains(name)) {
            return false;
        }

        name != MESSAGE_CREATE
            || self.messages.read().as_ref().is_none_or(|rule| rule.accepts(data, self.self_id.load(Ordering::Relaxed)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(json: &str) -> Box<RawValue> {
        RawValue::from_string(json.to_owned()).unwrap()
    }

    fn message(content: &str, bot: bool) -> Box<RawValue> {
        raw(&serde_json::json!({"id": "1", "channel_id": "2", "content": content, "author": {"id": "3", "bot": bot}})
            .to_string())
    }

    fn rule(prefixes: &[&str], mention: bool) -> MessageRule {
        MessageRule { prefixes: Some(prefixes.iter().map(|prefix| (*prefix).into()).collect()), mention }
    }

    #[test]
    fn prefixes_decide() {
        let prefix_rule = rule(&["!", "luna "], false);
        assert!(prefix_rule.accepts(&message("!ping", false), 9));
        assert!(prefix_rule.accepts(&message("luna ping", false), 9));
        assert!(!prefix_rule.accepts(&message("hello", false), 9));
        assert!(!prefix_rule.accepts(&message("!ping", true), 9));
        assert!(!prefix_rule.accepts(&message("", false), 9));
    }

    #[test]
    fn empty_prefix_matches_nothing() {
        assert!(!rule(&[""], false).accepts(&message("anything", false), 9));
    }

    #[test]
    fn escaped_content_is_compared_unescaped() {
        let prefix_rule = rule(&["\u{e9}"], false);
        assert!(prefix_rule.accepts(&raw(r#"{"content":"éping","author":{"id":"3"}}"#), 9));
    }

    #[test]
    fn webhooks_are_dropped() {
        let prefix_rule = rule(&["!"], false);
        assert!(!prefix_rule.accepts(&raw(r#"{"content":"!ping","webhook_id":"5","author":{"id":"3"}}"#), 9));
        assert!(prefix_rule.accepts(&raw(r#"{"content":"!ping","webhook_id":null,"author":{"id":"3"}}"#), 9));
    }

    #[test]
    fn mentions_of_the_bot() {
        let prefix_rule = rule(&[], true);
        assert!(prefix_rule.accepts(&message("<@9> ping", false), 9));
        assert!(prefix_rule.accepts(&message("<@!9> ping", false), 9));
        assert!(!prefix_rule.accepts(&message("<@8> ping", false), 9));
        assert!(!prefix_rule.accepts(&message("<@9>ping", false), 9));
        assert!(prefix_rule.accepts(&message("<@8> ping", false), 0));
        assert!(!rule(&[], false).accepts(&message("<@9> ping", false), 9));
    }

    #[test]
    fn resolved_prefixes_drop_only_unusable_messages() {
        let prefix_rule = MessageRule { prefixes: None, mention: false };
        assert!(prefix_rule.accepts(&message("anything", false), 9));
        assert!(!prefix_rule.accepts(&message("anything", true), 9));
        assert!(!prefix_rule.accepts(&message("", false), 9));
    }

    #[test]
    fn malformed_messages_are_forwarded() {
        assert!(rule(&["!"], false).accepts(&raw(r#"{"content":5}"#), 9));
    }

    #[test]
    fn filter_applies_rule_to_messages_only() {
        let filter = EventFilter::default();
        let hello = message("hello", false);
        assert!(filter.forwards("MESSAGE_CREATE", &hello));
        filter.set_message_rule(Some(rule(&["!"], false)));
        assert!(!filter.forwards("MESSAGE_CREATE", &hello));
        assert!(filter.forwards("MESSAGE_UPDATE", &hello));
        filter.set_names(Some(HashSet::from(["MESSAGE_CREATE".into()])));
        assert!(!filter.forwards("MESSAGE_UPDATE", &hello));
        assert!(filter.forwards("MESSAGE_CREATE", &message("!ping", false)));
        filter.set_dispatch(false);
        assert!(!filter.forwards("MESSAGE_CREATE", &message("!ping", false)));
    }
}
