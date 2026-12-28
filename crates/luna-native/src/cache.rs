use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use luna_core::cache::{self as core, Cache as CoreCache, ResourceKind, models};

#[pyclass(frozen, from_py_object, module = "luna._native")]
#[derive(Clone)]
pub struct ResourcePolicy {
    pub(crate) inner: core::ResourcePolicy,
}

#[pymethods]
impl ResourcePolicy {
    #[new]
    fn new(enabled: bool, max_entries: Option<usize>, ttl: Option<f64>) -> PyResult<Self> {
        if ttl.is_some_and(|seconds| !seconds.is_finite() || seconds <= 0.0) {
            return Err(PyValueError::new_err("ttl must be a positive number of seconds"));
        }
        let ttl = ttl.map(Duration::from_secs_f64);

        if max_entries == Some(0) {
            return Err(PyValueError::new_err("max_entries must be positive; disable the resource instead"));
        }

        Ok(Self { inner: core::ResourcePolicy { enabled, max_entries, ttl } })
    }

    #[getter]
    fn enabled(&self) -> bool {
        self.inner.enabled
    }

    #[getter]
    fn max_entries(&self) -> Option<usize> {
        self.inner.max_entries
    }

    #[getter]
    fn ttl(&self) -> Option<f64> {
        self.inner.ttl.map(|ttl| ttl.as_secs_f64())
    }
}

#[pyclass(frozen, from_py_object, module = "luna._native")]
#[derive(Clone)]
pub struct CachePolicy {
    pub(crate) inner: core::CachePolicy,
}

#[pymethods]
impl CachePolicy {
    #[new]
    #[expect(clippy::too_many_arguments)]
    fn new(
        guilds: ResourcePolicy,
        channels: ResourcePolicy,
        roles: ResourcePolicy,
        emojis: ResourcePolicy,
        users: ResourcePolicy,
        members: ResourcePolicy,
        messages: ResourcePolicy,
        voice_states: ResourcePolicy,
        messages_per_channel: Option<usize>,
        member_guilds: Option<HashSet<u64>>,
        message_content: bool,
    ) -> Self {
        Self {
            inner: core::CachePolicy {
                guilds: guilds.inner,
                channels: channels.inner,
                roles: roles.inner,
                emojis: emojis.inner,
                users: users.inner,
                members: members.inner,
                messages: messages.inner,
                voice_states: voice_states.inner,
                messages_per_channel,
                member_guilds,
                message_content,
            },
        }
    }
}

macro_rules! model {
    ($name:ident, $core:ty { $($field:ident: $ty:ty),* $(,)? } { $($extra:tt)* }) => {
        #[pyclass(frozen, module = "luna._native")]
        pub struct $name {
            pub(crate) inner: Arc<$core>,
        }

        #[pymethods]
        impl $name {
            $(
                #[getter]
                fn $field(&self) -> $ty {
                    self.inner.$field.clone().into()
                }
            )*

            fn __eq__(&self, other: &Self) -> bool {
                self.inner == other.inner
            }

            $($extra)*
        }
    };
}

fn image_hash(hash: Option<&models::ImageHash>) -> Option<String> {
    hash.map(models::ImageHash::to_hash_string)
}

fn owned(text: &str) -> String {
    text.to_owned()
}

fn owned_option(text: Option<&str>) -> Option<String> {
    text.map(str::to_owned)
}

fn raw_id(id: Option<models::Id>) -> Option<u64> {
    id.map(models::Id::get)
}

model!(User, models::User { id: u64, discriminator: u16, bot: bool, system: bool, public_flags: u32 } {
    #[getter]
    fn username(&self) -> String {
        owned(&self.inner.username)
    }

    #[getter]
    fn global_name(&self) -> Option<String> {
        owned_option(self.inner.global_name.as_deref())
    }

    #[getter]
    fn avatar(&self) -> Option<String> {
        image_hash(self.inner.avatar.as_ref())
    }

    #[getter]
    fn created_at_ms(&self) -> i64 {
        models::snowflake_timestamp(self.inner.id)
    }

    fn __repr__(&self) -> String {
        format!("User(id={}, username={:?})", self.inner.id, self.inner.username)
    }
});

model!(Guild, models::Guild { id: u64, owner_id: u64, member_count: u32, premium_tier: u8, unavailable: bool, large: bool } {
    #[getter]
    fn name(&self) -> String {
        owned(&self.inner.name)
    }

    #[getter]
    fn icon(&self) -> Option<String> {
        image_hash(self.inner.icon.as_ref())
    }

    #[getter]
    fn features(&self) -> Vec<String> {
        self.inner.features.iter().map(|feature| owned(feature)).collect()
    }

    #[getter]
    fn preferred_locale(&self) -> String {
        owned(&self.inner.preferred_locale)
    }

    fn __repr__(&self) -> String {
        format!("Guild(id={}, name={:?})", self.inner.id, self.inner.name)
    }
});

#[pyclass(frozen, module = "luna._native", get_all)]
pub struct Overwrite {
    id: u64,
    kind: u8,
    allow: u64,
    deny: u64,
}

model!(Channel, models::Channel {
    id: u64, kind: u8, position: i32, nsfw: bool, rate_limit_per_user: u32,
} {
    #[getter]
    fn guild_id(&self) -> Option<u64> {
        raw_id(self.inner.guild_id)
    }

    #[getter]
    fn parent_id(&self) -> Option<u64> {
        raw_id(self.inner.parent_id)
    }

    #[getter]
    fn owner_id(&self) -> Option<u64> {
        raw_id(self.inner.owner_id)
    }

    #[getter]
    fn name(&self) -> Option<String> {
        owned_option(self.inner.name.as_deref())
    }

    #[getter]
    fn topic(&self) -> Option<String> {
        owned_option(self.inner.topic.as_deref())
    }

    #[getter]
    fn overwrites(&self) -> Vec<Overwrite> {
        self.inner
            .overwrites
            .iter()
            .map(|overwrite| Overwrite {
                id: overwrite.id,
                kind: overwrite.kind,
                allow: overwrite.allow,
                deny: overwrite.deny,
            })
            .collect()
    }

    fn __repr__(&self) -> String {
        format!("Channel(id={}, name={:?})", self.inner.id, self.inner.name)
    }
});

model!(Role, models::Role {
    id: u64, guild_id: u64, color: u32, position: i32, permissions: u64, hoist: bool, managed: bool, mentionable: bool,
} {
    #[getter]
    fn name(&self) -> String {
        owned(&self.inner.name)
    }

    #[getter]
    fn icon(&self) -> Option<String> {
        image_hash(self.inner.icon.as_ref())
    }
});

model!(Emoji, models::Emoji { id: u64, guild_id: u64, animated: bool, available: bool, managed: bool } {
    #[getter]
    fn name(&self) -> String {
        owned(&self.inner.name)
    }

    #[getter]
    fn roles(&self) -> Vec<u64> {
        self.inner.roles.to_vec()
    }
});

model!(Member, models::Member {
    guild_id: u64, user_id: u64, joined_at: Option<i64>, premium_since: Option<i64>,
    communication_disabled_until: Option<i64>, flags: u32, pending: bool,
} {
    #[getter]
    fn nick(&self) -> Option<String> {
        owned_option(self.inner.nick.as_deref())
    }

    #[getter]
    fn avatar(&self) -> Option<String> {
        image_hash(self.inner.avatar.as_ref())
    }

    #[getter]
    fn roles(&self) -> Vec<u64> {
        self.inner.roles.to_vec()
    }
});

model!(Message, models::Message {
    id: u64, channel_id: u64, author_id: u64, edited_at: Option<i64>, kind: u8, flags: u32,
    pinned: bool, tts: bool, mention_everyone: bool, attachment_count: u16, embed_count: u16,
} {
    #[getter]
    fn guild_id(&self) -> Option<u64> {
        raw_id(self.inner.guild_id)
    }

    #[getter]
    fn webhook_id(&self) -> Option<u64> {
        raw_id(self.inner.webhook_id)
    }

    #[getter]
    fn content(&self) -> String {
        owned(&self.inner.content)
    }

    #[getter]
    fn created_at_ms(&self) -> i64 {
        models::snowflake_timestamp(self.inner.id)
    }
});

model!(VoiceState, models::VoiceState {
    guild_id: u64, user_id: u64, self_mute: bool, self_deaf: bool, mute: bool, deaf: bool,
    self_stream: bool, self_video: bool, suppress: bool,
} {
    #[getter]
    fn channel_id(&self) -> Option<u64> {
        raw_id(self.inner.channel_id)
    }

    #[getter]
    fn session_id(&self) -> String {
        owned(&self.inner.session_id)
    }
});

#[pyclass(frozen, module = "luna._native", get_all)]
pub struct StoreStats {
    len: usize,
    hits: u64,
    misses: u64,
    evictions: u64,
}

#[pyclass(frozen, module = "luna._native")]
pub struct Cache {
    pub(crate) inner: Arc<CoreCache>,
}

fn resource_kind(name: &str) -> PyResult<ResourceKind> {
    ResourceKind::parse(name).ok_or_else(|| PyValueError::new_err(format!("unknown cache resource {name:?}")))
}

#[pymethods]
impl Cache {
    #[new]
    fn new(policy: &CachePolicy) -> Self {
        Self { inner: Arc::new(CoreCache::new(policy.inner.clone())) }
    }

    fn set_policy(&self, py: Python<'_>, policy: &CachePolicy) {
        let policy = policy.inner.clone();
        py.detach(|| self.inner.set_policy(policy));
    }

    fn current_user(&self) -> Option<User> {
        self.inner.current_user().map(|inner| User { inner })
    }

    fn guild(&self, guild_id: u64) -> Option<Guild> {
        self.inner.guilds.get(&guild_id, self.inner.now()).map(|inner| Guild { inner })
    }

    fn channel(&self, channel_id: u64) -> Option<Channel> {
        self.inner.channels.get(&channel_id, self.inner.now()).map(|inner| Channel { inner })
    }

    fn role(&self, role_id: u64) -> Option<Role> {
        self.inner.roles.get(&role_id, self.inner.now()).map(|inner| Role { inner })
    }

    fn emoji(&self, emoji_id: u64) -> Option<Emoji> {
        self.inner.emojis.get(&emoji_id, self.inner.now()).map(|inner| Emoji { inner })
    }

    fn user(&self, user_id: u64) -> Option<User> {
        self.inner.users.get(&user_id, self.inner.now()).map(|inner| User { inner })
    }

    fn member(&self, guild_id: u64, user_id: u64) -> Option<Member> {
        self.inner.members.get(&(guild_id, user_id), self.inner.now()).map(|inner| Member { inner })
    }

    fn message(&self, message_id: u64) -> Option<Message> {
        self.inner.messages.get(&message_id, self.inner.now()).map(|inner| Message { inner })
    }

    fn voice_state(&self, guild_id: u64, user_id: u64) -> Option<VoiceState> {
        self.inner.voice_states.get(&(guild_id, user_id), self.inner.now()).map(|inner| VoiceState { inner })
    }

    #[pyo3(signature = (guild_id, user_id, channel_id = None))]
    fn member_permissions(&self, guild_id: u64, user_id: u64, channel_id: Option<u64>) -> Option<u64> {
        self.inner.member_permissions(guild_id, user_id, channel_id)
    }

    fn guild_ids(&self) -> Vec<u64> {
        self.inner.guild_ids()
    }

    fn guild_channels(&self, guild_id: u64) -> Vec<Channel> {
        let now = self.inner.now();
        self.inner
            .guild_channel_ids(guild_id)
            .into_iter()
            .filter_map(|channel_id| self.inner.channels.get(&channel_id, now))
            .map(|inner| Channel { inner })
            .collect()
    }

    fn guild_roles(&self, guild_id: u64) -> Vec<Role> {
        let now = self.inner.now();
        self.inner
            .guild_role_ids(guild_id)
            .into_iter()
            .filter_map(|role_id| self.inner.roles.get(&role_id, now))
            .map(|inner| Role { inner })
            .collect()
    }

    fn guild_members(&self, py: Python<'_>, guild_id: u64) -> Vec<Member> {
        py.detach(|| self.inner.members.group_values(guild_id).into_iter().map(|inner| Member { inner }).collect())
    }

    fn guild_emojis(&self, py: Python<'_>, guild_id: u64) -> Vec<Emoji> {
        py.detach(|| self.inner.emojis.group_values(guild_id).into_iter().map(|inner| Emoji { inner }).collect())
    }

    fn channel_voice_states(&self, py: Python<'_>, channel_id: u64) -> Vec<VoiceState> {
        // Scans every voice state, so other Python threads run meanwhile.
        py.detach(|| {
            self.inner
                .voice_states
                .filter_values(|voice_state| raw_id(voice_state.channel_id) == Some(channel_id))
                .into_iter()
                .map(|inner| VoiceState { inner })
                .collect()
        })
    }

    /// Feeds a dispatch by hand. Shards do this automatically.
    fn apply(&self, py: Python<'_>, event: &str, data: &str) -> PyResult<()> {
        // A large GUILD_CREATE takes hundreds of milliseconds; other Python threads keep running.
        py.detach(|| -> Result<(), String> {
            // Borrowed, so the text is validated in place instead of copied.
            let raw: &serde_json::value::RawValue = serde_json::from_str(data).map_err(|error| error.to_string())?;
            self.inner.apply(event, raw);
            Ok(())
        })
        .map_err(PyValueError::new_err)
    }

    fn sweep(&self, py: Python<'_>) -> usize {
        py.detach(|| self.inner.sweep())
    }

    fn clear(&self, py: Python<'_>, resource: &str) -> PyResult<()> {
        let kind = resource_kind(resource)?;
        py.detach(|| self.inner.clear(kind));
        Ok(())
    }

    fn clear_all(&self, py: Python<'_>) {
        py.detach(|| self.inner.clear_all());
    }

    fn evict_guild(&self, py: Python<'_>, guild_id: u64) {
        py.detach(|| self.inner.evict_guild(guild_id));
    }

    fn stats(&self) -> HashMap<&'static str, StoreStats> {
        self.inner
            .stats()
            .into_iter()
            .map(|(kind, stats)| {
                let stats =
                    StoreStats { len: stats.len, hits: stats.hits, misses: stats.misses, evictions: stats.evictions };
                (kind.as_str(), stats)
            })
            .collect()
    }
}
