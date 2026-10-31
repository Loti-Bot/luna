//! Gateway close codes and what a client should do after each.
//! <https://docs.discord.com/developers/topics/opcodes-and-status-codes#gateway-gateway-close-event-codes>

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseAction {
    /// Reconnect and send Resume with the stored session.
    Resume,
    /// Reconnect with a fresh Identify; the session is gone.
    Reidentify,
    /// Reconnecting cannot succeed without a configuration change.
    Fatal,
}

#[must_use]
pub fn action_for(code: u16) -> CloseAction {
    match code {
        4004 | 4010..=4014 => CloseAction::Fatal,
        // 1000 and 1001 from the server end the session, like an Invalid Session.
        4007 | 4009 | 1000 | 1001 => CloseAction::Reidentify,
        _ => CloseAction::Resume,
    }
}

#[must_use]
pub fn describe(code: u16) -> &'static str {
    match code {
        4000 => "unknown error",
        4001 => "unknown opcode",
        4002 => "decode error",
        4003 => "not authenticated",
        4004 => "authentication failed: the token is invalid",
        4005 => "already authenticated",
        4007 => "invalid sequence number on resume",
        4008 => "gateway send rate limit exceeded",
        4009 => "session timed out",
        4010 => "invalid shard",
        4011 => "sharding required: increase the shard count",
        4012 => "invalid API version",
        4013 => "invalid intents",
        4014 => "disallowed intents: enable the privileged intents in the developer portal",
        _ => "connection closed",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_codes() {
        assert_eq!(action_for(4000), CloseAction::Resume);
        assert_eq!(action_for(4008), CloseAction::Resume);
        assert_eq!(action_for(4009), CloseAction::Reidentify);
        assert_eq!(action_for(4004), CloseAction::Fatal);
        assert_eq!(action_for(4014), CloseAction::Fatal);
        assert_eq!(action_for(1006), CloseAction::Resume);
    }
}
