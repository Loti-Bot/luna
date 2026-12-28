//! Cache throughput on gateway-shaped payloads.

#![recursion_limit = "256"]

mod fixtures;

use std::hint::black_box;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use luna_core::cache::{Cache, CachePolicy, ResourcePolicy, Store};
use serde_json::value::RawValue;

use fixtures::{Guild, chat};

fn raw(json: String) -> Box<RawValue> {
    RawValue::from_string(json).unwrap()
}

fn guild_create(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("guild_create");
    group.sample_size(10);

    for member_count in [10_000_u64, 100_000] {
        let payload = raw(Guild::new(1, member_count, 50, 40).create());
        group.throughput(Throughput::Bytes(payload.get().len() as u64));
        group.bench_function(format!("{}k_members", member_count / 1000), |bencher| {
            bencher.iter_batched(
                || Cache::new(CachePolicy::default()),
                |cache| {
                    cache.apply("GUILD_CREATE", &payload);
                    cache
                },
                BatchSize::PerIteration,
            );
        });
    }

    group.finish();
}

fn messages(criterion: &mut Criterion) {
    let guild = Guild::new(2, 200, 10, 8);
    let create = raw(guild.create());
    let burst: Vec<Box<RawValue>> = (0..1000).map(|index| raw(guild.message(index, chat(index)))).collect();

    let mut group = criterion.benchmark_group("message_create");
    group.throughput(Throughput::Elements(burst.len() as u64));
    group.bench_function("burst_1000", |bencher| {
        let cache = Cache::new(CachePolicy::default());
        cache.apply("GUILD_CREATE", &create);
        bencher.iter(|| {
            for message in &burst {
                cache.apply("MESSAGE_CREATE", message);
            }
        });
    });

    group.bench_function("burst_1000_no_content", |bencher| {
        let cache = Cache::new(CachePolicy { message_content: false, ..CachePolicy::default() });
        cache.apply("GUILD_CREATE", &create);
        bencher.iter(|| {
            for message in &burst {
                cache.apply("MESSAGE_CREATE", message);
            }
        });
    });
    group.finish();

    let presences: Vec<Box<RawValue>> = (0..1000).map(|index| raw(guild.presence(index))).collect();

    let mut group = criterion.benchmark_group("presence_update");
    group.throughput(Throughput::Elements(presences.len() as u64));
    group.bench_function("flood_1000", |bencher| {
        let cache = Cache::new(CachePolicy::default());
        cache.apply("GUILD_CREATE", &create);
        bencher.iter(|| {
            for presence in &presences {
                cache.apply("PRESENCE_UPDATE", presence);
            }
        });
    });
    group.finish();
}

fn lookups(criterion: &mut Criterion) {
    let guild = Guild::new(3, 10_000, 50, 40);
    let cache = Cache::new(CachePolicy::default());
    cache.apply("GUILD_CREATE", &raw(guild.create()));
    let now = cache.now();
    let member_ids = &guild.member_ids;

    let mut group = criterion.benchmark_group("lookup");
    group.throughput(Throughput::Elements(1000));
    group.bench_function("member_hit_1000", |bencher| {
        bencher.iter(|| {
            for user_id in &member_ids[..1000] {
                black_box(cache.members.get(&(guild.id, *user_id), now));
            }
        });
    });

    group.bench_function("user_miss_1000", |bencher| {
        bencher.iter(|| {
            for user_id in &member_ids[..1000] {
                black_box(cache.users.get(&(user_id + 1), now));
            }
        });
    });

    group.bench_function("member_permissions_1000", |bencher| {
        let channel = guild.channel_ids[0];
        bencher.iter(|| {
            for user_id in &member_ids[1..1001] {
                black_box(cache.member_permissions(guild.id, *user_id, Some(channel)));
            }
        });
    });
    group.finish();

    let mut group = criterion.benchmark_group("lookup_contended");
    group.throughput(Throughput::Elements(1000));
    let messages: Vec<Box<RawValue>> = (0..256).map(|index| raw(guild.message(index, "hi"))).collect();

    for reader_count in [1_usize, 4, 8] {
        group.bench_function(format!("member_get_{reader_count}r_1w"), |bencher| {
            bencher.iter_custom(|rounds| read_against_writer(&cache, &guild, &messages, reader_count, rounds));
        });
    }

    group.finish();
}

/// Readers race one thread writing members, as Python reads while a shard applies events.
/// Returns the wall time while every reader does `rounds` rounds, so the figure is per reader.
fn read_against_writer(
    cache: &Cache,
    guild: &Guild,
    messages: &[Box<RawValue>],
    reader_count: usize,
    rounds: u64,
) -> Duration {
    let now = cache.now();
    let should_stop = AtomicBool::new(false);

    let write_until_stopped = || {
        for message in messages.iter().cycle() {
            if should_stop.load(Ordering::Relaxed) {
                return;
            }
            cache.apply("MESSAGE_CREATE", message);
        }
    };
    let read_members = || {
        for _ in 0..rounds {
            for user_id in &guild.member_ids[..1000] {
                black_box(cache.members.get(&(guild.id, *user_id), now));
            }
        }
    };

    thread::scope(|scope| {
        let writer = scope.spawn(write_until_stopped);

        let start = Instant::now();
        let readers: Vec<_> = (0..reader_count).map(|_| scope.spawn(read_members)).collect();
        for reader in readers {
            reader.join().unwrap();
        }
        let elapsed = start.elapsed();

        should_stop.store(true, Ordering::Relaxed);
        writer.join().unwrap();
        elapsed
    })
}

fn eviction(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("store_eviction");
    group.throughput(Throughput::Elements(100_000));

    group.bench_function("insert_100k_into_10k_cap", |bencher| {
        bencher.iter_batched(
            || Store::<u64, u64>::new(ResourcePolicy::bounded(10_000)),
            |store| {
                for key in 0..100_000_u64 {
                    store.insert(key, key, u32::try_from(key / 1000).unwrap());
                }
                store
            },
            BatchSize::PerIteration,
        );
    });

    group.bench_function("insert_100k_unbounded", |bencher| {
        bencher.iter_batched(
            || Store::<u64, u64>::new(ResourcePolicy::UNBOUNDED),
            |store| {
                for key in 0..100_000_u64 {
                    store.insert(key, key, 0);
                }
                store
            },
            BatchSize::PerIteration,
        );
    });
    group.finish();
}

criterion_group!(benches, guild_create, messages, lookups, eviction);
criterion_main!(benches);
