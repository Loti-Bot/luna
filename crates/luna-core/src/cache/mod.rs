//! Gateway-fed cache with per-resource policies.
//!
//! Presences are never cached; they are the largest and fastest-changing payloads Discord
//! sends and bots that need them can listen for `PRESENCE_UPDATE` directly.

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
    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|k| k.as_str() == s)
    }
}

/// Owned copy of the cache contents, written to snapshots. Each value carries its age in
/// seconds so TTLs continue across restarts.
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
    /// The current user's id, or 0 before READY. Its members are pinned so permission checks
    /// for the bot keep working however full the member cache gets.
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
        Ok(v) => Some(v),
        Err(e) => {
            tracing::debug!(event, error = %e, "cache skipped an event it could not parse");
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
            emojis: Store::grouped(policy.emojis, |_, e| e.guild_id),
            users: Store::new(policy.users),
            members: Store::grouped(policy.members, |&(g, _), _| g),
            messages: Store::new(policy.messages),
            voice_states: Store::grouped(policy.voice_states, |&(g, _), _| g),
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
            self.members.retain(|(g, _), _| allowed.contains(g));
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
        self.guild_channels.lock().get(&guild_id).map(|s| s.iter().copied().collect()).unwrap_or_default()
    }

    #[must_use]
    pub fn guild_role_ids(&self, guild_id: u64) -> Vec<u64> {
        self.guild_roles.lock().get(&guild_id).map(|s| s.iter().copied().collect()).unwrap_or_default()
    }

    #[must_use]
    pub fn guild_ids(&self) -> Vec<u64> {
        self.guilds.filter_values(|_| true).iter().map(|g| g.id).collect()
    }

    fn put_channel(&self, channel: Channel, now: u32) {
        if !self.channels.enabled() {
            return;
        }
        if let Some(g) = channel.guild_id.map(Id::get) {
            self.guild_channels.lock().entry(g).or_default().insert(channel.id);
        }
        self.channels.insert(channel.id, channel, now);
    }

    fn drop_channel(&self, id: u64) {
        if let Some(c) = self.channels.remove(&id)
            && let Some(g) = c.guild_id.map(Id::get)
            && let Some(set) = self.guild_channels.lock().get_mut(&g)
        {
            set.remove(&id);
        }
        if let Some(ids) = self.channel_messages.lock().remove(&id) {
            for m in ids {
                self.messages.remove(&m);
            }
        } else {
            self.messages.retain(|_, m| m.channel_id != id);
        }
    }

    fn put_role(&self, role: Role, now: u32) {
        if !self.roles.enabled() {
            return;
        }
        self.guild_roles.lock().entry(role.guild_id).or_default().insert(role.id);
        self.roles.insert(role.id, role, now);
    }

    fn put_user(&self, user: User, now: u32) {
        if self.users.peek(&user.id).is_some_and(|u| *u == user) {
            return;
        }
        self.users.insert(user.id, user, now);
    }

    fn member_allowed(&self, guild_id: u64) -> bool {
        self.members.enabled() && self.policy.read().member_guilds.as_ref().is_none_or(|g| g.contains(&guild_id))
    }

    fn put_member(&self, wire: wire::WireMember, guild_id: u64, user_id: Option<u64>, now: u32) {
        let Some((member, user)) = wire.into_model(guild_id, user_id) else { return };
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
        let allowed = self.member_allowed(guild_id);
        let mut users = Vec::with_capacity(members.len());
        let mut kept = Vec::with_capacity(if allowed { members.len() } else { 0 });
        for wire in members {
            let Some((member, user)) = wire.into_model(guild_id, None) else { continue };
            users.extend(user.map(|u| (u.id, u)));
            if member.user_id == self_id || member.guild_id != guild_id {
                // Rare cases keep the per-member path: the pin, and a member naming another guild.
                self.put_member_model(member, now);
            } else if allowed {
                kept.push(((member.guild_id, member.user_id), member));
            }
        }
        self.users.insert_many(users, now, |old, new| old == new);
        self.members.insert_many(kept, now, |_, _| false);
    }

    fn put_message(&self, msg: Message, now: u32) {
        if !self.messages.enabled() {
            return;
        }
        let per_channel = self.policy.read().messages_per_channel;
        if let Some(cap) = per_channel {
            let mut index = self.channel_messages.lock();
            let ids = index.entry(msg.channel_id).or_default();
            if !ids.contains(&msg.id) {
                ids.push_back(msg.id);
            }
            while ids.len() > cap {
                if let Some(old) = ids.pop_front() {
                    self.messages.remove(&old);
                }
            }
        }
        self.messages.insert(msg.id, msg, now);
    }

    fn remove_guild(&self, guild_id: u64) {
        self.guilds.remove(&guild_id);
        let channels = self.guild_channels.lock().remove(&guild_id).unwrap_or_default();
        for c in channels {
            self.drop_channel(c);
        }
        self.channels.retain(|_, c| c.guild_id.map(Id::get) != Some(guild_id));
        let roles = self.guild_roles.lock().remove(&guild_id).unwrap_or_default();
        for r in roles {
            self.roles.remove(&r);
        }
        self.emojis.remove_group(guild_id);
        self.members.remove_group(guild_id);
        self.voice_states.remove_group(guild_id);
        self.messages.retain(|_, m| m.guild_id.map(Id::get) != Some(guild_id));
    }

    /// Drops everything belonging to a guild, for bots that only need some guilds cached.
    pub fn evict_guild(&self, guild_id: u64) {
        self.remove_guild(guild_id);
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
        let mut perms = self.roles.peek(&guild_id)?.permissions;
        for role in member.roles.iter().filter_map(|r| self.roles.peek(r)) {
            perms |= role.permissions;
        }
        if perms & ADMINISTRATOR != 0 {
            return Some(u64::MAX);
        }
        if let Some(channel_id) = channel_id {
            let mut channel = self.channels.peek(&channel_id)?;
            if THREAD_KINDS.contains(&channel.kind) {
                channel = self.channels.peek(&channel.parent_id?.get())?;
            }
            let find = |id: u64| channel.overwrites.iter().find(|o| o.id == id);
            if let Some(o) = find(guild_id) {
                perms = (perms & !o.deny) | o.allow;
            }
            let (mut allow, mut deny) = (0, 0);
            for o in channel.overwrites.iter().filter(|o| o.kind == 0 && member.roles.contains(&o.id)) {
                allow |= o.allow;
                deny |= o.deny;
            }
            perms = (perms & !deny) | allow;
            if let Some(o) = channel.overwrites.iter().find(|o| o.kind == 1 && o.id == user_id) {
                perms = (perms & !o.deny) | o.allow;
            }
        }
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        if member.communication_disabled_until.is_some_and(|until| until > now_ms) {
            perms &= VIEW_CHANNEL | READ_MESSAGE_HISTORY;
        }
        Some(perms)
    }

    /// Updates the cache from one dispatch. Unknown or malformed events are ignored.
    #[expect(clippy::too_many_lines)]
    pub fn apply(&self, event: &str, data: &RawValue) {
        let now = self.now();
        match event {
            "READY" => {
                if let Some(r) = decode::<wire::Ready>(event, data) {
                    let user = r.user.into_model();
                    self.set_current_user(user.clone());
                    self.put_user(user, now);
                }
            }
            "USER_UPDATE" => {
                if let Some(u) = decode::<wire::WireUser>(event, data) {
                    let user = u.into_model();
                    self.set_current_user(user.clone());
                    self.put_user(user, now);
                }
            }
            "GUILD_CREATE" | "GUILD_UPDATE" => {
                let Some(mut g) = decode::<wire::WireGuild>(event, data) else { return };
                let id = g.id.0;
                let base = self.guilds.peek(&id);
                self.guilds.insert(id, g.guild(base.as_deref()), now);
                for c in g.channels.take().into_iter().flatten().chain(g.threads.take().into_iter().flatten()) {
                    self.put_channel(c.into_model(Some(id)), now);
                }
                if let Some(roles) = g.roles.take() {
                    for r in roles {
                        self.put_role(r.into_model(id), now);
                    }
                }
                if let Some(emojis) = g.emojis.take() {
                    self.emojis.remove_group(id);
                    for e in emojis.into_iter().filter_map(|e| e.into_model(id)) {
                        self.emojis.insert(e.id, e, now);
                    }
                }
                for vs in g.voice_states.take().into_iter().flatten() {
                    if vs.channel_id.is_some() {
                        let state = vs.to_model(id);
                        self.voice_states.insert((id, state.user_id), state, now);
                    }
                }
                if let Some(members) = g.members.take() {
                    self.put_members(members, id, now);
                }
            }
            "GUILD_DELETE" => {
                let Some(d) = decode::<wire::GuildDelete>(event, data) else { return };
                if d.unavailable == Some(true) {
                    self.guilds.update(&d.id.0, now, |g| Guild { unavailable: true, ..g.clone() });
                } else {
                    self.remove_guild(d.id.0);
                }
            }
            "CHANNEL_CREATE" | "CHANNEL_UPDATE" | "THREAD_CREATE" | "THREAD_UPDATE" => {
                if let Some(c) = decode::<wire::WireChannel>(event, data) {
                    self.put_channel(c.into_model(None), now);
                }
            }
            "CHANNEL_DELETE" | "THREAD_DELETE" => {
                if let Some(c) = decode::<wire::IdOnly>(event, data) {
                    self.drop_channel(c.id.0);
                }
            }
            "GUILD_ROLE_CREATE" | "GUILD_ROLE_UPDATE" => {
                if let Some(r) = decode::<wire::RoleEvent>(event, data) {
                    self.put_role(r.role.into_model(r.guild_id.0), now);
                }
            }
            "GUILD_ROLE_DELETE" => {
                if let Some(r) = decode::<wire::RoleDelete>(event, data) {
                    self.roles.remove(&r.role_id.0);
                    if let Some(set) = self.guild_roles.lock().get_mut(&r.guild_id.0) {
                        set.remove(&r.role_id.0);
                    }
                }
            }
            "GUILD_EMOJIS_UPDATE" => {
                if let Some(e) = decode::<wire::EmojisUpdate>(event, data) {
                    let g = e.guild_id.0;
                    self.emojis.remove_group(g);
                    for emoji in e.emojis.into_iter().filter_map(|x| x.into_model(g)) {
                        self.emojis.insert(emoji.id, emoji, now);
                    }
                }
            }
            "GUILD_MEMBER_ADD" | "GUILD_MEMBER_UPDATE" => {
                let Some(m) = decode::<wire::WireMember>(event, data) else { return };
                let Some(g) = m.guild_id.map(|g| g.0) else { return };
                if event == "GUILD_MEMBER_ADD" {
                    self.guilds
                        .update(&g, now, |x| Guild { member_count: x.member_count.saturating_add(1), ..x.clone() });
                }
                self.put_member(m, g, None, now);
            }
            "GUILD_MEMBER_REMOVE" => {
                if let Some(r) = decode::<wire::MemberRemove>(event, data) {
                    let g = r.guild_id.0;
                    self.members.remove(&(g, r.user.id.0));
                    self.guilds
                        .update(&g, now, |x| Guild { member_count: x.member_count.saturating_sub(1), ..x.clone() });
                }
            }
            "GUILD_MEMBERS_CHUNK" => {
                if let Some(c) = decode::<wire::MembersChunk>(event, data) {
                    self.put_members(c.members, c.guild_id.0, now);
                }
            }
            "MESSAGE_CREATE" | "MESSAGE_UPDATE" => {
                let Some(mut m) = decode::<wire::WireMessage>(event, data) else { return };
                let keep_content = self.policy.read().message_content;
                let base = self.messages.peek(&m.id.0);
                if event == "MESSAGE_UPDATE" && base.is_none() && m.author.is_none() {
                    return;
                }
                if let Some(msg) = m.merge(base.as_deref(), keep_content) {
                    self.put_message(msg, now);
                }
                let author_id = m.author.as_ref().map(|a| a.id.0);
                if let (Some(member), Some(g)) = (m.member.take(), m.guild_id) {
                    self.put_member(member, g.0, author_id, now);
                }
                if let Some(author) = m.author.take() {
                    self.put_user(author.into_model(), now);
                }
            }
            "MESSAGE_DELETE" => {
                if let Some(d) = decode::<wire::MessageDelete>(event, data) {
                    self.messages.remove(&d.id.0);
                    if let Some(ids) = self.channel_messages.lock().get_mut(&d.channel_id.0) {
                        ids.retain(|i| *i != d.id.0);
                    }
                }
            }
            "MESSAGE_DELETE_BULK" => {
                if let Some(d) = decode::<wire::MessageDeleteBulk>(event, data) {
                    let ids: HashSet<u64> = d.ids.iter().map(|i| i.0).collect();
                    for id in &ids {
                        self.messages.remove(id);
                    }
                    if let Some(index) = self.channel_messages.lock().get_mut(&d.channel_id.0) {
                        index.retain(|i| !ids.contains(i));
                    }
                }
            }
            "VOICE_STATE_UPDATE" => {
                let Some(vs) = decode::<wire::WireVoiceState>(event, data) else { return };
                let Some(g) = vs.guild_id.map(|g| g.0) else { return };
                if vs.channel_id.is_some() {
                    let state = vs.to_model(g);
                    self.voice_states.insert((g, state.user_id), state, now);
                } else {
                    self.voice_states.remove(&(g, vs.user_id.0));
                }
                if let Some(member) = vs.member {
                    self.put_member(member, g, Some(vs.user_id.0), now);
                }
            }
            _ => {}
        }
    }

    /// Drops expired entries everywhere and releases spare memory.
    pub fn sweep(&self) -> usize {
        let now = self.now();
        let removed = self.guilds.sweep(now)
            + self.channels.sweep(now)
            + self.roles.sweep(now)
            + self.emojis.sweep(now)
            + self.users.sweep(now)
            + self.members.sweep(now)
            + self.messages.sweep(now)
            + self.voice_states.sweep(now);
        let mut index = self.channel_messages.lock();
        index.retain(|_, ids| {
            ids.retain(|id| self.messages.peek(id).is_some());
            !ids.is_empty()
        });
        index.shrink_to_fit();
        removed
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
        ResourceKind::ALL
            .into_iter()
            .map(|k| {
                let s = match k {
                    ResourceKind::Guilds => self.guilds.stats(),
                    ResourceKind::Channels => self.channels.stats(),
                    ResourceKind::Roles => self.roles.stats(),
                    ResourceKind::Emojis => self.emojis.stats(),
                    ResourceKind::Users => self.users.stats(),
                    ResourceKind::Members => self.members.stats(),
                    ResourceKind::Messages => self.messages.stats(),
                    ResourceKind::VoiceStates => self.voice_states.stats(),
                };
                (k, s)
            })
            .collect()
    }

    #[must_use]
    pub fn dump(&self) -> CacheDump {
        fn owned<V: Clone>(v: Vec<(Arc<V>, u32)>) -> Vec<(V, u32)> {
            v.into_iter().map(|(v, age)| ((*v).clone(), age)).collect()
        }
        let now = self.now();
        CacheDump {
            current_user: self.current_user().map(|u| (*u).clone()),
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
        if let Some(u) = dump.current_user {
            self.set_current_user(u);
        }
        for (g, age) in dump.guilds {
            self.guilds.insert_aged(g.id, g, now, age);
        }
        for (c, age) in dump.channels {
            if let Some(g) = c.guild_id.map(Id::get) {
                self.guild_channels.lock().entry(g).or_default().insert(c.id);
            }
            self.channels.insert_aged(c.id, c, now, age);
        }
        for (r, age) in dump.roles {
            self.guild_roles.lock().entry(r.guild_id).or_default().insert(r.id);
            self.roles.insert_aged(r.id, r, now, age);
        }
        for (e, age) in dump.emojis {
            self.emojis.insert_aged(e.id, e, now, age);
        }
        for (u, age) in dump.users {
            self.users.insert_aged(u.id, u, now, age);
        }
        let self_id = self.self_id.load(Ordering::Relaxed);
        for (m, age) in dump.members {
            if m.user_id == self_id {
                self.members.insert_pinned((m.guild_id, m.user_id), m, now);
            } else if self.member_allowed(m.guild_id) {
                self.members.insert_aged((m.guild_id, m.user_id), m, now, age);
            }
        }
        let per_channel = self.policy.read().messages_per_channel;
        let mut messages = dump.messages;
        messages.sort_unstable_by_key(|(m, _)| m.id);
        for (m, age) in messages {
            if per_channel.is_some() {
                self.channel_messages.lock().entry(m.channel_id).or_default().push_back(m.id);
            }
            self.messages.insert_aged(m.id, m, now, age);
        }
        for (v, age) in dump.voice_states {
            self.voice_states.insert_aged((v.guild_id, v.user_id), v, now, age);
        }
        self.guilds.finish_import();
        self.channels.finish_import();
        self.roles.finish_import();
        self.emojis.finish_import();
        self.users.finish_import();
        self.members.finish_import();
        self.messages.finish_import();
        self.voice_states.finish_import();
        if let Some(cap) = per_channel {
            let mut index = self.channel_messages.lock();
            for ids in index.values_mut() {
                while ids.len() > cap {
                    if let Some(old) = ids.pop_front() {
                        self.messages.remove(&old);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(s: &str) -> Box<RawValue> {
        RawValue::from_string(s.to_owned()).unwrap()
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
            let m = format!(
                r#"{{"id":"{id}","channel_id":"9","author":{{"id":"5","username":"u"}},"content":"m{id}","type":0}}"#
            );
            cache.apply("MESSAGE_CREATE", &raw(&m));
        }
        assert!(cache.messages.peek(&1).is_none());
        assert!(cache.messages.peek(&3).is_some());
        cache.apply(
            "MESSAGE_UPDATE",
            &raw(r#"{"id":"3","channel_id":"9","edited_timestamp":"2021-01-01T00:00:00+00:00"}"#),
        );
        let m = cache.messages.peek(&3).unwrap();
        assert_eq!(&*m.content, "m3");
        assert_eq!(m.edited_at, Some(1_609_459_200_000));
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
            let m = format!(r#"{{"guild_id":"7","user":{{"id":"{id}","username":"m"}},"roles":[]}}"#);
            cache.apply("GUILD_MEMBER_ADD", &raw(&m));
        }
        assert!(cache.members.len() <= 16);
        assert!(cache.members.peek(&(100, 1)).is_some(), "kept despite member_guilds and the cap");
        assert!(cache.member_permissions(100, 1, Some(200)).is_some());

        let restored = Cache::new(CachePolicy { members: ResourcePolicy::bounded(1), ..CachePolicy::default() });
        restored.restore(cache.dump());
        assert!(restored.members.peek(&(100, 1)).is_some(), "still pinned after a snapshot restore");
    }

    fn member_json(guild: Option<u64>, id: u64) -> String {
        let guild = guild.map(|g| format!(r#""guild_id":"{g}","#)).unwrap_or_default();
        format!(r#"{{{guild}"user":{{"id":"{id}","username":"u{id}"}},"roles":["{}"],"nick":"n{id}"}}"#, id % 3 + 1)
    }

    fn sorted_dump(cache: &Cache) -> (Vec<Member>, Vec<User>) {
        let dump = cache.dump();
        let mut members: Vec<Member> = dump.members.into_iter().map(|(m, _)| m).collect();
        let mut users: Vec<User> = dump.users.into_iter().map(|(u, _)| u).collect();
        members.sort_unstable_by_key(|m| (m.guild_id, m.user_id));
        users.sort_unstable_by_key(|u| u.id);
        (members, users)
    }

    #[test]
    fn batched_members_match_one_at_a_time() {
        for member_guilds in [None, Some(HashSet::from([7])), Some(HashSet::from([100]))] {
            let policy = CachePolicy { member_guilds, ..CachePolicy::default() };
            let ids = (1..=300).chain([5]);
            let list: Vec<String> = ids.clone().map(|id| member_json(None, id)).collect();
            let batched = Cache::new(policy.clone());
            let single = Cache::new(policy);
            for c in [&batched, &single] {
                c.apply("READY", &raw(r#"{"user":{"id":"2","username":"bot"}}"#));
            }
            batched
                .apply("GUILD_MEMBERS_CHUNK", &raw(&format!(r#"{{"guild_id":"100","members":[{}]}}"#, list.join(","))));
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
        let list: Vec<String> = (1..=40).map(|id| member_json(None, id)).collect();
        let chunk = raw(&format!(r#"{{"guild_id":"100","members":[{}]}}"#, list.join(",")));
        cache.apply("GUILD_MEMBERS_CHUNK", &chunk);
        let before = cache.users.peek(&1).unwrap();
        cache.apply("GUILD_MEMBERS_CHUNK", &chunk);
        assert!(Arc::ptr_eq(&before, &cache.users.peek(&1).unwrap()), "an identical user is not replaced");

        let list: Vec<String> = (1..=5000).map(|id| member_json(None, id)).collect();
        cache.apply("GUILD_MEMBERS_CHUNK", &raw(&format!(r#"{{"guild_id":"100","members":[{}]}}"#, list.join(","))));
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
