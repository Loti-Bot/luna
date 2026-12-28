//! What each event costs a shard. Mirrors `gateway::shard::handle` minus the socket.

#![recursion_limit = "256"]

mod fixtures;

use std::borrow::Cow;
use std::collections::HashSet;
use std::hint::black_box;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use luna_core::cache::{Cache, CachePolicy};
use luna_core::gateway::counts::EventCounts;
use luna_core::gateway::{EventFilter, MessageRule, ShardEvent};
use serde::Deserialize;
use serde_json::value::RawValue;

use fixtures::{BOT_ID, Guild, chat, frame};

#[derive(Deserialize)]
struct Frame<'a> {
    #[allow(dead_code)]
    op: u8,
    #[serde(borrow, default)]
    d: Option<&'a RawValue>,
    #[serde(default)]
    s: Option<u64>,
    #[serde(borrow, default)]
    t: Option<Cow<'a, str>>,
}

struct Pipeline {
    cache: Cache,
    filter: EventFilter,
    counts: EventCounts,
}

impl Pipeline {
    fn new(guild: &Guild, rule: Option<MessageRule>) -> Self {
        let cache = Cache::new(CachePolicy::default());
        cache.apply("GUILD_CREATE", &RawValue::from_string(guild.create()).unwrap());
        let filter = EventFilter::default();
        filter.set_self_id(BOT_ID);
        filter.set_message_rule(rule);

        Self { cache, filter, counts: EventCounts::default() }
    }

    fn handle(&self, bytes: &[u8]) -> Option<ShardEvent> {
        let frame: Frame<'_> = serde_json::from_slice(bytes).ok()?;
        let (Some(seq), Some(name), Some(data)) = (frame.s, frame.t, frame.d) else { return None };

        self.cache.apply(&name, data);
        let forwarded = self.filter.forwards(&name, data);
        self.counts.record(&name, forwarded);
        forwarded.then(|| ShardEvent::Dispatch { shard_id: 0, name: name.into(), seq, data: data.to_owned() })
    }
}

fn stream(criterion: &mut Criterion, name: &str, frames: &[String], pipeline: &Pipeline) {
    let mut group = criterion.benchmark_group("dispatch");
    group.throughput(Throughput::Elements(frames.len() as u64));
    group.bench_function(name, |bencher| {
        bencher.iter(|| {
            for frame in frames {
                black_box(pipeline.handle(frame.as_bytes()));
            }
        });
    });
    group.finish();
}

fn dispatch(criterion: &mut Criterion) {
    let guild = Guild::new(4, 200, 10, 8);
    let prefix = Some(MessageRule { prefixes: Some(vec!["!".into()]), mention: true });

    let chat_frames: Vec<String> =
        (0..1000).map(|index| frame("MESSAGE_CREATE", index, &guild.message(index, chat(index)))).collect();
    stream(criterion, "message_chat_no_rule_1000", &chat_frames, &Pipeline::new(&guild, None));
    stream(criterion, "message_chat_prefix_rule_1000", &chat_frames, &Pipeline::new(&guild, prefix.clone()));

    let presence_frames: Vec<String> =
        (0..1000).map(|index| frame("PRESENCE_UPDATE", index, &guild.presence(index))).collect();
    stream(criterion, "presence_flood_1000", &presence_frames, &Pipeline::new(&guild, prefix.clone()));

    let typing_frames: Vec<String> =
        (0..1000).map(|index| frame("TYPING_START", index, &guild.typing(index))).collect();
    stream(criterion, "typing_1000", &typing_frames, &Pipeline::new(&guild, prefix.clone()));

    // A bot that only listens for messages: everything else is counted and dropped.
    let subscribed_pipeline = Pipeline::new(&guild, prefix);
    let subscribed = ["MESSAGE_CREATE", "INTERACTION_CREATE", "GUILD_CREATE", "READY"];
    subscribed_pipeline.filter.set_names(Some(subscribed.into_iter().map(Into::into).collect::<HashSet<_>>()));
    stream(criterion, "typing_unsubscribed_1000", &typing_frames, &subscribed_pipeline);
}

criterion_group!(benches, dispatch);
criterion_main!(benches);
