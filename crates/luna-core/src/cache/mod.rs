//! Gateway-fed cache with per-resource policies. Presences are never cached: they are large and change constantly.

pub mod models;
mod policy;
mod store;
mod wire;

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

pub use models::{
    Channel, CompactString, Emoji, Guild, Id, ImageHash, Member, Message, Overwrite, Role, User, VoiceState,
};
pub use policy::{CachePolicy, ResourcePolicy};
pub use store::{Clock, FastMap, FastSet, Store, StoreStats};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResourceKind {
    Guilds,
    Channels,
    Roles,
    Emojis,
    Users,
    Members,
    Messages,
    VoiceStates,
}

impl ResourceKind {
    pub const ALL: [Self; 8] = [
        Self::Guilds,
        Self::Channels,
        Self::Roles,
        Self::Emojis,
        Self::Users,
        Self::Members,
        Self::Messages,
        Self::VoiceStates,
    ];

    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Guilds => "guilds",
            Self::Channels => "channels",
            Self::Roles => "roles",
            Self::Emojis => "emojis",
            Self::Users => "users",
            Self::Members => "members",
            Self::Messages => "messages",
            Self::VoiceStates => "voice_states",
        }
    }

    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_str() == name)
    }
}

/// Each value carries its age in seconds so TTLs continue across restarts.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct CacheDump {
    pub current_user: Option<User>,
    pub guilds: Vec<(Guild, u32)>,
    pub channels: Vec<(Channel, u32)>,
    pub roles: Vec<(Role, u32)>,
    pub emojis: Vec<(Emoji, u32)>,
    pub users: Vec<(User, u32)>,
    pub members: Vec<(Member, u32)>,
    pub messages: Vec<(Message, u32)>,
    pub voice_states: Vec<(VoiceState, u32)>,
}

#[derive(Debug)]
pub struct Cache {
    clock: Clock,
    policy: RwLock<CachePolicy>,
    current_user: RwLock<Option<Arc<User>>>,
    /// 0 before READY. The bot's own members are pinned so its permission checks survive a full member cache.
    self_id: AtomicU64,
    pub guilds: Store<u64, Guild>,
    pub channels: Store<u64, Channel>,
    pub roles: Store<u64, Role>,
    pub emojis: Store<u64, Emoji>,
    pub users: Store<u64, User>,
    pub members: Store<(u64, u64), Member>,
    pub messages: Store<u64, Message>,
    pub voice_states: Store<(u64, u64), VoiceState>,
    guild_channels: Mutex<FastMap<u64, FastSet<u64>>>,
    guild_roles: Mutex<FastMap<u64, FastSet<u64>>>,
    channel_messages: Mutex<FastMap<u64, VecDeque<u64>>>,
}

fn decode<'a, T: Deserialize<'a>>(event: &str, data: &'a RawValue) -> Option<T> {
    match serde_json::from_str(data.get()) {
        Ok(payload) => Some(payload),
        Err(error) => {
            tracing::debug!(event, %error, "cache skipped an event it could not parse");
            None
        }
    }
}

impl Cache {
    #[must_use]
    pub fn new(policy: CachePolicy) -> Self {
        Self {
            clock: Clock::default(),
            guilds: Store::new(policy.guilds),
            channels: Store::new(policy.channels),
            roles: Store::new(policy.roles),
            emojis: Store::grouped(policy.emojis, |_, emoji| emoji.guild_id),
            users: Store::new(policy.users),
            members: Store::grouped(policy.members, |&(guild_id, _), _| guild_id),
            messages: Store::new(policy.messages),
            voice_states: Store::grouped(policy.voice_states, |&(guild_id, _), _| guild_id),
            policy: RwLock::new(policy),
            current_user: RwLock::new(None),
            self_id: AtomicU64::new(0),
            guild_channels: Mutex::new(FastMap::default()),
            guild_roles: Mutex::new(FastMap::default()),
            channel_messages: Mutex::new(FastMap::default()),
        }
    }

    #[must_use]
    pub fn now(&self) -> u32 {
        self.clock.now()
    }

    #[must_use]
    pub fn policy(&self) -> CachePolicy {
        self.policy.read().clone()
    }

    /// Applies a new policy immediately: disabled stores are cleared, shrunk ones evicted.
    pub fn set_policy(&self, policy: CachePolicy) {
        let now = self.now();

        self.guilds.set_policy(policy.guilds, now);
        self.channels.set_policy(policy.channels, now);
        self.roles.set_policy(policy.roles, now);
        self.emojis.set_policy(policy.emojis, now);
        self.users.set_policy(policy.users, now);
        self.members.set_policy(policy.members, now);
        self.messages.set_policy(policy.messages, now);
        self.voice_states.set_policy(policy.voice_states, now);

        if let Some(allowed) = &policy.member_guilds {
            self.members.retain(|(guild_id, _), _| allowed.contains(guild_id));
        }
        if !policy.messages.enabled || policy.messages_per_channel.is_none() {
            self.channel_messages.lock().clear();
        }

        *self.policy.write() = policy;
    }

    #[must_use]
    pub fn current_user(&self) -> Option<Arc<User>> {
        self.current_user.read().clone()
    }

    fn set_current_user(&self, user: User) {
        self.self_id.store(user.id, Ordering::Relaxed);
        *self.current_user.write() = Some(Arc::new(user));
    }

    #[must_use]
    pub fn guild_channel_ids(&self, guild_id: u64) -> Vec<u64> {
        self.guild_channels.lock().get(&guild_id).map(|ids| ids.iter().copied().collect()).unwrap_or_default()
    }

    #[must_use]
    pub fn guild_role_ids(&self, guild_id: u64) -> Vec<u64> {
        self.guild_roles.lock().get(&guild_id).map(|ids| ids.iter().copied().collect()).unwrap_or_default()
    }

    #[must_use]
    pub fn guild_ids(&self) -> Vec<u64> {
        self.guilds.filter_values(|_| true).iter().map(|guild| guild.id).collect()
    }

    fn put_channel(&self, channel: Channel, now: u32) {
        if !self.channels.enabled() {
            return;
        }

        if let Some(guild_id) = channel.guild_id.map(Id::get) {
            self.guild_channels.lock().entry(guild_id).or_default().insert(channel.id);
        }
        self.channels.insert(channel.id, channel, now);
    }

    fn drop_channel(&self, channel_id: u64) {
        if let Some(channel) = self.channels.remove(&channel_id)
            && let Some(guild_id) = channel.guild_id.map(Id::get)
            && let Some(channel_ids) = self.guild_channels.lock().get_mut(&guild_id)
        {
            channel_ids.remove(&channel_id);
        }

        if let Some(message_ids) = self.channel_messages.lock().remove(&channel_id) {
            for message_id in message_ids {
                self.messages.remove(&message_id);
            }
        } else {
            self.messages.retain(|_, message| message.channel_id != channel_id);
        }
    }

    fn put_role(&self, role: Role, now: u32) {
        if !self.roles.enabled() {
            return;
        }

        self.guild_roles.lock().entry(role.guild_id).or_default().insert(role.id);
        self.roles.insert(role.id, role, now);
    }

    fn replace_emojis(&self, guild_id: u64, emojis: Vec<wire::WireEmoji>, now: u32) {
        self.emojis.remove_group(guild_id);

        for emoji in emojis.into_iter().filter_map(|emoji| emoji.into_model(guild_id)) {
            self.emojis.insert(emoji.id, emoji, now);
        }
    }

    fn put_user(&self, user: User, now: u32) {
        if self.users.peek(&user.id).is_some_and(|cached| *cached == user) {
            return;
        }

        self.users.insert(user.id, user, now);
    }

    fn member_allowed(&self, guild_id: u64) -> bool {
        self.members.enabled()
            && self.policy.read().member_guilds.as_ref().is_none_or(|allowed| allowed.contains(&guild_id))
    }

    fn put_member(&self, payload: wire::WireMember, guild_id: u64, user_id: Option<u64>, now: u32) {
        let Some((member, user)) = payload.into_model(guild_id, user_id) else { return };

        if let Some(user) = user {
            self.put_user(user, now);
        }
        self.put_member_model(member, now);
    }

    fn put_member_model(&self, member: Member, now: u32) {
        let key = (member.guild_id, member.user_id);
        if member.user_id == self.self_id.load(Ordering::Relaxed) {
            self.members.insert_pinned(key, member, now);
        } else if self.member_allowed(member.guild_id) {
            self.members.insert(key, member, now);
        }
    }

    /// [`Cache::put_member`] for a whole member list, batching the store writes.
    fn put_members(&self, members: Vec<wire::WireMember>, guild_id: u64, now: u32) {
        let self_id = self.self_id.load(Ordering::Relaxed);
        let is_allowed = self.member_allowed(guild_id);
        let mut users = Vec::with_capacity(members.len());
        let mut kept_members = Vec::with_capacity(if is_allowed { members.len() } else { 0 });

        for payload in members {
            let Some((member, user)) = payload.into_model(guild_id, None) else { continue };
            users.extend(user.map(|user| (user.id, user)));

            if member.user_id == self_id || member.guild_id != guild_id {
                // Rare cases keep the per-member path: the pin, and a member naming another guild.
                self.put_member_model(member, now);
            } else if is_allowed {
                kept_members.push(((member.guild_id, member.user_id), member));
            }
        }

        self.users.insert_many(users, now, |old, new| old == new);
        self.members.insert_many(kept_members, now, |_, _| false);
    }

    fn put_message(&self, message: Message, now: u32) {
        if !self.messages.enabled() {
            return;
        }

        let messages_per_channel = self.policy.read().messages_per_channel;
        if let Some(message_cap) = messages_per_channel {
            let mut channel_messages = self.channel_messages.lock();
            let message_ids = channel_messages.entry(message.channel_id).or_default();
            if !message_ids.contains(&message.id) {
                message_ids.push_back(message.id);
            }
            self.drop_oldest_messages(message_ids, message_cap);
        }
        self.messages.insert(message.id, message, now);
    }

    fn drop_oldest_messages(&self, message_ids: &mut VecDeque<u64>, message_cap: usize) {
        while message_ids.len() > message_cap
            && let Some(oldest_id) = message_ids.pop_front()
        {
            self.messages.remove(&oldest_id);
        }
    }

    /// Drops everything belonging to a guild, for bots that only need some guilds cached.
    pub fn evict_guild(&self, guild_id: u64) {
        self.guilds.remove(&guild_id);

        let channel_ids = self.guild_channels.lock().remove(&guild_id).unwrap_or_default();
        for channel_id in channel_ids {
            self.drop_channel(channel_id);
        }
        self.channels.retain(|_, channel| channel.guild_id.map(Id::get) != Some(guild_id));

        let role_ids = self.guild_roles.lock().remove(&guild_id).unwrap_or_default();
        for role_id in role_ids {
            self.roles.remove(&role_id);
        }

        self.emojis.remove_group(guild_id);
        self.members.remove_group(guild_id);
        self.voice_states.remove_group(guild_id);
        self.messages.retain(|_, message| message.guild_id.map(Id::get) != Some(guild_id));
    }

    /// Computes a member's permissions from cached roles and overwrites, following
    /// <https://docs.discord.com/developers/topics/permissions#permission-overwrites>.
    /// Returns `None` when the guild, member, `@everyone` role or channel is not cached.
    #[must_use]
    pub fn member_permissions(&self, guild_id: u64, user_id: u64, channel_id: Option<u64>) -> Option<u64> {
        const ADMINISTRATOR: u64 = 1 << 3;
        const VIEW_CHANNEL: u64 = 1 << 10;
        const READ_MESSAGE_HISTORY: u64 = 1 << 16;
        const THREAD_KINDS: [u8; 3] = [10, 11, 12];

        let guild = self.guilds.peek(&guild_id)?;
        if guild.owner_id == user_id {
            return Some(u64::MAX);
        }

        let member = self.members.peek(&(guild_id, user_id))?;
        // The `@everyone` role has the guild's own id.
        let mut permissions = self.roles.peek(&guild_id)?.permissions;
        for role in member.roles.iter().filter_map(|role_id| self.roles.peek(role_id)) {
            permissions |= role.permissions;
        }
        if permissions & ADMINISTRATOR != 0 {
            return Some(u64::MAX);
        }

        if let Some(channel_id) = channel_id {
            let mut channel = self.channels.peek(&channel_id)?;
            if THREAD_KINDS.contains(&channel.kind) {
                channel = self.channels.peek(&channel.parent_id?.get())?;
            }
            permissions = apply_overwrites(permissions, &channel.overwrites, guild_id, user_id, &member.roles);
        }

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX));
        if member.communication_disabled_until.is_some_and(|until| until > now_ms) {
            permissions &= VIEW_CHANNEL | READ_MESSAGE_HISTORY;
        }

        Some(permissions)
    }

    /// Updates the cache from one dispatch. Unknown or malformed events are ignored.
    pub fn apply(&self, event: &str, data: &RawValue) {
        let now = self.now();

        match event {
            "READY" => {
                let Some(ready) = decode::<wire::Ready>(event, data) else { return };
                self.apply_current_user(ready.user, now);
            }
            "USER_UPDATE" => {
                let Some(user) = decode::<wire::WireUser>(event, data) else { return };
                self.apply_current_user(user, now);
            }
            "GUILD_CREATE" | "GUILD_UPDATE" => {
                let Some(guild) = decode::<wire::WireGuild>(event, data) else { return };
                self.apply_guild(guild, now);
            }
            "GUILD_DELETE" => {
                let Some(deleted) = decode::<wire::GuildDelete>(event, data) else { return };
                self.apply_guild_delete(&deleted, now);
            }
            "CHANNEL_CREATE" | "CHANNEL_UPDATE" | "THREAD_CREATE" | "THREAD_UPDATE" => {
                let Some(channel) = decode::<wire::WireChannel>(event, data) else { return };
                self.put_channel(channel.into_model(None), now);
            }
            "CHANNEL_DELETE" | "THREAD_DELETE" => {
                let Some(channel) = decode::<wire::IdOnly>(event, data) else { return };
                self.drop_channel(channel.id.0);
            }
            "GUILD_ROLE_CREATE" | "GUILD_ROLE_UPDATE" => {
                let Some(payload) = decode::<wire::RoleEvent>(event, data) else { return };
                self.put_role(payload.role.into_model(payload.guild_id.0), now);
            }
            "GUILD_ROLE_DELETE" => {
                let Some(deleted) = decode::<wire::RoleDelete>(event, data) else { return };
                self.apply_role_delete(&deleted);
            }
            "GUILD_EMOJIS_UPDATE" => {
                let Some(payload) = decode::<wire::EmojisUpdate>(event, data) else { return };
                self.replace_emojis(payload.guild_id.0, payload.emojis, now);
            }
            "GUILD_MEMBER_ADD" | "GUILD_MEMBER_UPDATE" => {
                let Some(member) = decode::<wire::WireMember>(event, data) else { return };
                let Some(guild_id) = member.guild_id.map(|id| id.0) else { return };

                if event == "GUILD_MEMBER_ADD" {
                    self.update_member_count(guild_id, now, |member_count| member_count.saturating_add(1));
                }
                self.put_member(member, guild_id, None, now);
            }
            "GUILD_MEMBER_REMOVE" => {
                let Some(removed) = decode::<wire::MemberRemove>(event, data) else { return };
                let guild_id = removed.guild_id.0;

                self.members.remove(&(guild_id, removed.user.id.0));
                self.update_member_count(guild_id, now, |member_count| member_count.saturating_sub(1));
            }
            "GUILD_MEMBERS_CHUNK" => {
                let Some(chunk) = decode::<wire::MembersChunk>(event, data) else { return };
                self.put_members(chunk.members, chunk.guild_id.0, now);
            }
            "MESSAGE_CREATE" | "MESSAGE_UPDATE" => {
                let Some(message) = decode::<wire::WireMessage>(event, data) else { return };
                self.apply_message(event, message, now);
            }
            "MESSAGE_DELETE" => {
                let Some(deleted) = decode::<wire::MessageDelete>(event, data) else { return };
                self.apply_message_delete(&deleted);
            }
            "MESSAGE_DELETE_BULK" => {
                let Some(deleted) = decode::<wire::MessageDeleteBulk>(event, data) else { return };
                self.apply_message_delete_bulk(&deleted);
            }
            "VOICE_STATE_UPDATE" => {
                let Some(voice_state) = decode::<wire::WireVoiceState>(event, data) else { return };
                self.apply_voice_state(voice_state, now);
            }
            _ => {}
        }
    }

    fn apply_current_user(&self, payload: wire::WireUser, now: u32) {
        let user = payload.into_model();
        self.set_current_user(user.clone());
        self.put_user(user, now);
    }

    fn apply_guild(&self, payload: wire::WireGuild, now: u32) {
        let guild_id = payload.id.0;
        let cached = self.guilds.peek(&guild_id);
        self.guilds.insert(guild_id, payload.guild(cached.as_deref()), now);

        let channels = payload.channels.into_iter().flatten();
        let threads = payload.threads.into_iter().flatten();
        for channel in channels.chain(threads) {
            self.put_channel(channel.into_model(Some(guild_id)), now);
        }

        for role in payload.roles.into_iter().flatten() {
            self.put_role(role.into_model(guild_id), now);
        }

        if let Some(emojis) = payload.emojis {
            self.replace_emojis(guild_id, emojis, now);
        }

        let voice_states = payload.voice_states.into_iter().flatten();
        for voice_state in voice_states.filter(|voice_state| voice_state.channel_id.is_some()) {
            let voice_state = voice_state.to_model(guild_id);
            self.voice_states.insert((guild_id, voice_state.user_id), voice_state, now);
        }

        if let Some(members) = payload.members {
            self.put_members(members, guild_id, now);
        }
    }

    fn apply_guild_delete(&self, deleted: &wire::GuildDelete, now: u32) {
        let guild_id = deleted.id.0;
        if deleted.unavailable == Some(true) {
            self.guilds.update(&guild_id, now, |guild| Guild { unavailable: true, ..guild.clone() });
        } else {
            self.evict_guild(guild_id);
        }
    }

    fn apply_role_delete(&self, deleted: &wire::RoleDelete) {
        let role_id = deleted.role_id.0;
        self.roles.remove(&role_id);

        if let Some(role_ids) = self.guild_roles.lock().get_mut(&deleted.guild_id.0) {
            role_ids.remove(&role_id);
        }
    }

    fn update_member_count(&self, guild_id: u64, now: u32, change: impl FnOnce(u32) -> u32) {
        self.guilds.update(&guild_id, now, |guild| Guild { member_count: change(guild.member_count), ..guild.clone() });
    }

    fn apply_message(&self, event: &str, payload: wire::WireMessage, now: u32) {
        let keep_content = self.policy.read().message_content;
        let cached = self.messages.peek(&payload.id.0);
        if event == "MESSAGE_UPDATE" && cached.is_none() && payload.author.is_none() {
            return;
        }

        if let Some(message) = payload.merge(cached.as_deref(), keep_content) {
            self.put_message(message, now);
        }

        let author_id = payload.author.as_ref().map(|author| author.id.0);
        if let (Some(member), Some(guild_id)) = (payload.member, payload.guild_id) {
            self.put_member(member, guild_id.0, author_id, now);
        }
        if let Some(author) = payload.author {
            self.put_user(author.into_model(), now);
        }
    }

    fn apply_message_delete(&self, deleted: &wire::MessageDelete) {
        let deleted_id = deleted.id.0;
        self.messages.remove(&deleted_id);

        if let Some(message_ids) = self.channel_messages.lock().get_mut(&deleted.channel_id.0) {
            message_ids.retain(|message_id| *message_id != deleted_id);
        }
    }

    fn apply_message_delete_bulk(&self, deleted: &wire::MessageDeleteBulk) {
        let deleted_ids: HashSet<u64> = deleted.ids.iter().map(|id| id.0).collect();
        for message_id in &deleted_ids {
            self.messages.remove(message_id);
        }

        if let Some(message_ids) = self.channel_messages.lock().get_mut(&deleted.channel_id.0) {
            message_ids.retain(|message_id| !deleted_ids.contains(message_id));
        }
    }

    fn apply_voice_state(&self, payload: wire::WireVoiceState, now: u32) {
        let Some(guild_id) = payload.guild_id.map(|id| id.0) else { return };
        let user_id = payload.user_id.0;

        if payload.channel_id.is_some() {
            self.voice_states.insert((guild_id, user_id), payload.to_model(guild_id), now);
        } else {
            self.voice_states.remove(&(guild_id, user_id));
        }

        if let Some(member) = payload.member {
            self.put_member(member, guild_id, Some(user_id), now);
        }
    }

    /// Drops expired entries everywhere and releases spare memory.
    pub fn sweep(&self) -> usize {
        let now = self.now();
        let removed_count = self.guilds.sweep(now)
            + self.channels.sweep(now)
            + self.roles.sweep(now)
            + self.emojis.sweep(now)
            + self.users.sweep(now)
            + self.members.sweep(now)
            + self.messages.sweep(now)
            + self.voice_states.sweep(now);

        let mut channel_messages = self.channel_messages.lock();
        channel_messages.retain(|_, message_ids| {
            message_ids.retain(|message_id| self.messages.peek(message_id).is_some());
            !message_ids.is_empty()
        });
        channel_messages.shrink_to_fit();

        removed_count
    }

    pub fn clear(&self, kind: ResourceKind) {
        match kind {
            ResourceKind::Guilds => self.guilds.clear(),
            ResourceKind::Channels => {
                self.channels.clear();
                self.guild_channels.lock().clear();
            }
            ResourceKind::Roles => {
                self.roles.clear();
                self.guild_roles.lock().clear();
            }
            ResourceKind::Emojis => self.emojis.clear(),
            ResourceKind::Users => self.users.clear(),
            ResourceKind::Members => self.members.clear(),
            ResourceKind::Messages => {
                self.messages.clear();
                self.channel_messages.lock().clear();
            }
            ResourceKind::VoiceStates => self.voice_states.clear(),
        }
    }

    pub fn clear_all(&self) {
        for kind in ResourceKind::ALL {
            self.clear(kind);
        }
    }

    #[must_use]
    pub fn stats(&self) -> Vec<(ResourceKind, StoreStats)> {
        ResourceKind::ALL.into_iter().map(|kind| (kind, self.store_stats(kind))).collect()
    }

    fn store_stats(&self, kind: ResourceKind) -> StoreStats {
        match kind {
            ResourceKind::Guilds => self.guilds.stats(),
            ResourceKind::Channels => self.channels.stats(),
            ResourceKind::Roles => self.roles.stats(),
            ResourceKind::Emojis => self.emojis.stats(),
            ResourceKind::Users => self.users.stats(),
            ResourceKind::Members => self.members.stats(),
            ResourceKind::Messages => self.messages.stats(),
            ResourceKind::VoiceStates => self.voice_states.stats(),
        }
    }

    #[must_use]
    pub fn dump(&self) -> CacheDump {
        fn owned<V: Clone>(entries: Vec<(Arc<V>, u32)>) -> Vec<(V, u32)> {
            entries.into_iter().map(|(resource, age)| ((*resource).clone(), age)).collect()
        }

        let now = self.now();
        CacheDump {
            current_user: self.current_user().map(|user| (*user).clone()),
            guilds: owned(self.guilds.export(now)),
            channels: owned(self.channels.export(now)),
            roles: owned(self.roles.export(now)),
            emojis: owned(self.emojis.export(now)),
            users: owned(self.users.export(now)),
            members: owned(self.members.export(now)),
            messages: owned(self.messages.export(now)),
            voice_states: owned(self.voice_states.export(now)),
        }
    }

    /// Loads a dump under the current policy: disabled kinds and expired entries are skipped.
    pub fn restore(&self, dump: CacheDump) {
        let now = self.now();
        if let Some(user) = dump.current_user {
            self.set_current_user(user);
        }

        for (guild, age) in dump.guilds {
            self.guilds.insert_aged(guild.id, guild, now, age);
        }

        for (channel, age) in dump.channels {
            if let Some(guild_id) = channel.guild_id.map(Id::get) {
                self.guild_channels.lock().entry(guild_id).or_default().insert(channel.id);
            }
            self.channels.insert_aged(channel.id, channel, now, age);
        }

        for (role, age) in dump.roles {
            self.guild_roles.lock().entry(role.guild_id).or_default().insert(role.id);
            self.roles.insert_aged(role.id, role, now, age);
        }

        for (emoji, age) in dump.emojis {
            self.emojis.insert_aged(emoji.id, emoji, now, age);
        }

        for (user, age) in dump.users {
            self.users.insert_aged(user.id, user, now, age);
        }

        let self_id = self.self_id.load(Ordering::Relaxed);
        for (member, age) in dump.members {
            let key = (member.guild_id, member.user_id);
            if member.user_id == self_id {
                self.members.insert_pinned(key, member, now);
            } else if self.member_allowed(member.guild_id) {
                self.members.insert_aged(key, member, now, age);
            }
        }

        let messages_per_channel = self.policy.read().messages_per_channel;
        let mut messages = dump.messages;
        messages.sort_unstable_by_key(|(message, _)| message.id);
        for (message, age) in messages {
            if messages_per_channel.is_some() {
                self.channel_messages.lock().entry(message.channel_id).or_default().push_back(message.id);
            }
            self.messages.insert_aged(message.id, message, now, age);
        }

        for (voice_state, age) in dump.voice_states {
            self.voice_states.insert_aged((voice_state.guild_id, voice_state.user_id), voice_state, now, age);
        }

        self.guilds.finish_import();
        self.channels.finish_import();
        self.roles.finish_import();
        self.emojis.finish_import();
        self.users.finish_import();
        self.members.finish_import();
        self.messages.finish_import();
        self.voice_states.finish_import();

        let Some(message_cap) = messages_per_channel else { return };
        for message_ids in self.channel_messages.lock().values_mut() {
            self.drop_oldest_messages(message_ids, message_cap);
        }
    }
}

/// Discord's order: `@everyone`, then all of the member's roles at once, then the member.
fn apply_overwrites(
    mut permissions: u64,
    overwrites: &[Overwrite],
    guild_id: u64,
    user_id: u64,
    role_ids: &[u64],
) -> u64 {
    if let Some(everyone) = overwrites.iter().find(|overwrite| overwrite.id == guild_id) {
        permissions = (permissions & !everyone.deny) | everyone.allow;
    }

    let mut allow = 0;
    let mut deny = 0;
    for overwrite in overwrites.iter().filter(|overwrite| overwrite.kind == 0 && role_ids.contains(&overwrite.id)) {
        allow |= overwrite.allow;
        deny |= overwrite.deny;
    }
    permissions = (permissions & !deny) | allow;

    if let Some(own) = overwrites.iter().find(|overwrite| overwrite.kind == 1 && overwrite.id == user_id) {
        permissions = (permissions & !own.deny) | own.allow;
    }

    permissions
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(json: &str) -> Box<RawValue> {
        RawValue::from_string(json.to_owned()).unwrap()
    }

    const GUILD: &str = r#"{
        "id": "100", "name": "Luna", "icon": null, "owner_id": "1", "member_count": 2,
        "channels": [{"id": "200", "type": 0, "name": "general", "position": 0,
                      "permission_overwrites": [{"id": "100", "type": 0, "allow": "0", "deny": "2048"}]}],
        "roles": [{"id": "100", "name": "@everyone", "permissions": "1071698660929", "position": 0}],
        "members": [{"user": {"id": "1", "username": "owner", "discriminator": "0", "avatar": null},
                     "roles": [], "joined_at": "2021-01-01T00:00:00+00:00"}],
        "emojis": [{"id": "300", "name": "luna", "roles": []}]
    }"#;

    #[test]
    fn guild_create_fills_every_store() {
        let cache = Cache::new(CachePolicy::default());
        cache.apply("GUILD_CREATE", &raw(GUILD));
        let now = cache.now();
        assert_eq!(&*cache.guilds.get(&100, now).unwrap().name, "Luna");
        let channel = cache.channels.get(&200, now).unwrap();
        assert_eq!(channel.guild_id.map(Id::get), Some(100));
        assert_eq!(channel.overwrites[0].deny, 2048);
        assert_eq!(cache.roles.get(&100, now).unwrap().permissions, 1_071_698_660_929);
        assert_eq!(cache.members.get(&(100, 1), now).unwrap().joined_at, Some(1_609_459_200_000));
        assert_eq!(&*cache.users.get(&1, now).unwrap().username, "owner");
        assert_eq!(cache.guild_channel_ids(100), vec![200]);
        assert!(cache.emojis.get(&300, now).is_some());
    }

    #[test]
    fn guild_delete_removes_dependents_unless_unavailable() {
        let cache = Cache::new(CachePolicy::default());
        cache.apply("GUILD_CREATE", &raw(GUILD));
        cache.apply("GUILD_DELETE", &raw(r#"{"id":"100","unavailable":true}"#));
        assert!(cache.guilds.peek(&100).unwrap().unavailable);
        assert!(cache.channels.peek(&200).is_some());
        cache.apply("GUILD_DELETE", &raw(r#"{"id":"100"}"#));
        assert!(cache.guilds.peek(&100).is_none());
        assert!(cache.channels.peek(&200).is_none());
        assert!(cache.members.peek(&(100, 1)).is_none());
        assert!(cache.roles.peek(&100).is_none());
    }

    #[test]
    fn messages_respect_per_channel_cap_and_partial_updates() {
        let policy = CachePolicy { messages_per_channel: Some(2), ..CachePolicy::default() };
        let cache = Cache::new(policy);
        for id in 1..=3 {
            let payload = format!(
                r#"{{"id":"{id}","channel_id":"9","author":{{"id":"5","username":"u"}},"content":"m{id}","type":0}}"#
            );
            cache.apply("MESSAGE_CREATE", &raw(&payload));
        }
        assert!(cache.messages.peek(&1).is_none());
        assert!(cache.messages.peek(&3).is_some());
        cache.apply(
            "MESSAGE_UPDATE",
            &raw(r#"{"id":"3","channel_id":"9","edited_timestamp":"2021-01-01T00:00:00+00:00"}"#),
        );
        let message = cache.messages.peek(&3).unwrap();
        assert_eq!(&*message.content, "m3");
        assert_eq!(message.edited_at, Some(1_609_459_200_000));
        cache.apply("MESSAGE_DELETE_BULK", &raw(r#"{"ids":["2","3"],"channel_id":"9"}"#));
        assert!(cache.messages.is_empty());
    }

    #[test]
    fn member_guild_filter_and_content_stripping() {
        let policy =
            CachePolicy { member_guilds: Some(HashSet::from([7])), message_content: false, ..CachePolicy::default() };
        let cache = Cache::new(policy);
        cache.apply("GUILD_CREATE", &raw(GUILD));
        assert!(cache.members.is_empty());
        assert!(cache.users.peek(&1).is_some(), "users are still cached");
        cache.apply(
            "MESSAGE_CREATE",
            &raw(r#"{"id":"1","channel_id":"9","author":{"id":"5","username":"u"},"content":"secret"}"#),
        );
        assert_eq!(&*cache.messages.peek(&1).unwrap().content, "");
    }

    #[test]
    fn dump_and_restore_round_trip() {
        let cache = Cache::new(CachePolicy::default());
        cache.apply("GUILD_CREATE", &raw(GUILD));
        let dump = cache.dump();
        let restored = Cache::new(CachePolicy::minimal());
        restored.restore(dump);
        assert!(restored.guilds.peek(&100).is_some());
        assert!(restored.members.is_empty(), "minimal policy skips members on restore");
        assert_eq!(restored.guild_channel_ids(100), vec![200]);
    }

    #[test]
    fn permissions_apply_overwrites() {
        let cache = Cache::new(CachePolicy::default());
        cache.apply("GUILD_CREATE", &raw(GUILD));
        cache.apply(
            "GUILD_MEMBER_ADD",
            &raw(r#"{"guild_id":"100","user":{"id":"2","username":"m"},"roles":[],"joined_at":"2021-01-01T00:00:00+00:00"}"#),
        );
        let base = cache.member_permissions(100, 2, None).unwrap();
        assert_eq!(base, 1_071_698_660_929);
        let in_channel = cache.member_permissions(100, 2, Some(200)).unwrap();
        assert_eq!(in_channel & 2048, 0, "@everyone overwrite denies SEND_MESSAGES");
        assert_eq!(cache.member_permissions(100, 1, Some(200)), Some(u64::MAX), "owner has everything");
        assert_eq!(cache.member_permissions(100, 99, None), None);
    }

    #[test]
    fn own_member_outlives_a_full_member_cache() {
        let policy = CachePolicy {
            members: ResourcePolicy::bounded(16),
            member_guilds: Some(HashSet::from([7])),
            ..CachePolicy::default()
        };
        let cache = Cache::new(policy);
        cache.apply("READY", &raw(r#"{"user":{"id":"1","username":"bot"}}"#));
        cache.apply("GUILD_CREATE", &raw(GUILD));
        for id in 2..200 {
            let payload = format!(r#"{{"guild_id":"7","user":{{"id":"{id}","username":"m"}},"roles":[]}}"#);
            cache.apply("GUILD_MEMBER_ADD", &raw(&payload));
        }
        assert!(cache.members.len() <= 16);
        assert!(cache.members.peek(&(100, 1)).is_some(), "kept despite member_guilds and the cap");
        assert!(cache.member_permissions(100, 1, Some(200)).is_some());

        let restored = Cache::new(CachePolicy { members: ResourcePolicy::bounded(1), ..CachePolicy::default() });
        restored.restore(cache.dump());
        assert!(restored.members.peek(&(100, 1)).is_some(), "still pinned after a snapshot restore");
    }

    fn member_json(guild_id: Option<u64>, id: u64) -> String {
        let guild_field = guild_id.map(|guild_id| format!(r#""guild_id":"{guild_id}","#)).unwrap_or_default();
        format!(
            r#"{{{guild_field}"user":{{"id":"{id}","username":"u{id}"}},"roles":["{}"],"nick":"n{id}"}}"#,
            id % 3 + 1
        )
    }

    fn sorted_dump(cache: &Cache) -> (Vec<Member>, Vec<User>) {
        let dump = cache.dump();
        let mut members: Vec<Member> = dump.members.into_iter().map(|(member, _)| member).collect();
        let mut users: Vec<User> = dump.users.into_iter().map(|(user, _)| user).collect();
        members.sort_unstable_by_key(|member| (member.guild_id, member.user_id));
        users.sort_unstable_by_key(|user| user.id);
        (members, users)
    }

    #[test]
    fn batched_members_match_one_at_a_time() {
        for member_guilds in [None, Some(HashSet::from([7])), Some(HashSet::from([100]))] {
            let policy = CachePolicy { member_guilds, ..CachePolicy::default() };
            let ids = (1..=300).chain([5]);
            let members: Vec<String> = ids.clone().map(|id| member_json(None, id)).collect();
            let batched = Cache::new(policy.clone());
            let single = Cache::new(policy);
            for cache in [&batched, &single] {
                cache.apply("READY", &raw(r#"{"user":{"id":"2","username":"bot"}}"#));
            }
            batched.apply(
                "GUILD_MEMBERS_CHUNK",
                &raw(&format!(r#"{{"guild_id":"100","members":[{}]}}"#, members.join(","))),
            );
            for id in ids {
                single.apply("GUILD_MEMBER_ADD", &raw(&member_json(Some(100), id)));
            }
            assert_eq!(sorted_dump(&batched), sorted_dump(&single));
            assert!(batched.members.peek(&(100, 2)).is_some(), "own member is kept and pinned");
        }
    }

    #[test]
    fn batched_members_keep_unchanged_users_and_respect_caps() {
        let policy = CachePolicy {
            users: ResourcePolicy::bounded(64),
            members: ResourcePolicy::bounded(64),
            ..CachePolicy::default()
        };
        let cache = Cache::new(policy);
        let members: Vec<String> = (1..=40).map(|id| member_json(None, id)).collect();
        let chunk = raw(&format!(r#"{{"guild_id":"100","members":[{}]}}"#, members.join(",")));
        cache.apply("GUILD_MEMBERS_CHUNK", &chunk);
        let before = cache.users.peek(&1).unwrap();
        cache.apply("GUILD_MEMBERS_CHUNK", &chunk);
        assert!(Arc::ptr_eq(&before, &cache.users.peek(&1).unwrap()), "an identical user is not replaced");

        let members: Vec<String> = (1..=5000).map(|id| member_json(None, id)).collect();
        cache.apply("GUILD_MEMBERS_CHUNK", &raw(&format!(r#"{{"guild_id":"100","members":[{}]}}"#, members.join(","))));
        assert!(cache.members.len() <= 64 && cache.users.len() <= 64);
        assert!(cache.members.stats().evictions > 0);
        assert_eq!(cache.members.group_values(100).len(), cache.members.len(), "group index matches after eviction");
    }

    #[test]
    fn malformed_events_are_ignored() {
        let cache = Cache::new(CachePolicy::default());
        cache.apply("GUILD_CREATE", &raw(r#"{"id": {"nested": true}}"#));
        cache.apply("MESSAGE_CREATE", &raw("[]"));
        assert!(cache.guilds.is_empty());
    }
}
