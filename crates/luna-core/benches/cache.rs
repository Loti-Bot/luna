//! Cache throughput on gateway-shaped payloads: large `GUILD_CREATE`s, message bursts, store
//! lookups, eviction under a bounded policy, and read contention.

#![recursion_limit = "256"]

mod fixtures;

use std::hint::black_box;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Instant;

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use luna_core::cache::{Cache, CachePolicy, ResourcePolicy, Store};
use serde_json::value::RawValue;

use fixtures::{Guild, chat};

fn raw(s: String) -> Box<RawValue> {
    RawValue::from_string(s).unwrap()
}

fn guild_create(c: &mut Criterion) {
    let mut group = c.benchmark_group("guild_create");
    group.sample_size(10);
    for members in [10_000_u64, 100_000] {
        let payload = raw(Guild::new(1, members, 50, 40).create());
        group.throughput(Throughput::Bytes(payload.get().len() as u64));
        group.bench_function(format!("{}k_members", members / 1000), |b| {
            b.iter_batched(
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

fn messages(c: &mut Criterion) {
    let guild = Guild::new(2, 200, 10, 8);
    let create = raw(guild.create());
    let burst: Vec<Box<RawValue>> = (0..1000).map(|i| raw(guild.message(i, chat(i)))).collect();
    let mut group = c.benchmark_group("message_create");
    group.throughput(Throughput::Elements(burst.len() as u64));
    group.bench_function("burst_1000", |b| {
        let cache = Cache::new(CachePolicy::default());
        cache.apply("GUILD_CREATE", &create);
        b.iter(|| {
            for m in &burst {
                cache.apply("MESSAGE_CREATE", m);
            }
        });
    });
    group.bench_function("burst_1000_no_content", |b| {
        let cache = Cache::new(CachePolicy { message_content: false, ..CachePolicy::default() });
        cache.apply("GUILD_CREATE", &create);
        b.iter(|| {
            for m in &burst {
                cache.apply("MESSAGE_CREATE", m);
            }
        });
    });
    group.finish();

    let presences: Vec<Box<RawValue>> = (0..1000).map(|i| raw(guild.presence(i))).collect();
    let mut group = c.benchmark_group("presence_update");
    group.throughput(Throughput::Elements(presences.len() as u64));
    group.bench_function("flood_1000", |b| {
        let cache = Cache::new(CachePolicy::default());
        cache.apply("GUILD_CREATE", &create);
        b.iter(|| {
            for p in &presences {
                cache.apply("PRESENCE_UPDATE", p);
            }
        });
    });
    group.finish();
}

fn lookups(c: &mut Criterion) {
    let guild = Guild::new(3, 10_000, 50, 40);
    let cache = Cache::new(CachePolicy::default());
    cache.apply("GUILD_CREATE", &raw(guild.create()));
    let now = cache.now();
    let ids = &guild.member_ids;

    let mut group = c.benchmark_group("lookup");
    group.throughput(Throughput::Elements(1000));
    group.bench_function("member_hit_1000", |b| {
        b.iter(|| {
            for uid in &ids[..1000] {
                black_box(cache.members.get(&(guild.id, *uid), now));
            }
        });
    });
    group.bench_function("user_miss_1000", |b| {
        b.iter(|| {
            for uid in &ids[..1000] {
                black_box(cache.users.get(&(uid + 1), now));
            }
        });
    });
    group.bench_function("member_permissions_1000", |b| {
        let channel = guild.channel_ids[0];
        b.iter(|| {
            for uid in &ids[1..1001] {
                black_box(cache.member_permissions(guild.id, *uid, Some(channel)));
            }
        });
    });
    group.finish();

    let mut group = c.benchmark_group("lookup_contended");
    group.throughput(Throughput::Elements(1000));
    // Readers race one thread writing members, as Python reads while a shard applies events.
    let messages: Vec<Box<RawValue>> = (0..256).map(|i| raw(guild.message(i, "hi"))).collect();
    let messages = &messages;
    for readers in [1_usize, 4, 8] {
        group.bench_function(format!("member_get_{readers}r_1w"), |b| {
            b.iter_custom(|iters| {
                let stop = AtomicBool::new(false);
                let (cache, stop) = (&cache, &stop);
                // Wall time while every reader does `iters` rounds, so the figure is per reader.
                thread::scope(|s| {
                    let w = s.spawn(move || {
                        let mut i = 0;
                        while !stop.load(Ordering::Relaxed) {
                            cache.apply("MESSAGE_CREATE", &messages[i % messages.len()]);
                            i += 1;
                        }
                    });
                    let start = Instant::now();
                    let handles: Vec<_> = (0..readers)
                        .map(|_| {
                            s.spawn(|| {
                                for _ in 0..iters {
                                    for uid in &ids[..1000] {
                                        black_box(cache.members.get(&(guild.id, *uid), now));
                                    }
                                }
                            })
                        })
                        .collect();
                    for h in handles {
                        h.join().unwrap();
                    }
                    let elapsed = start.elapsed();
                    stop.store(true, Ordering::Relaxed);
                    w.join().unwrap();
                    elapsed
                })
            });
        });
    }
    group.finish();
}

fn eviction(c: &mut Criterion) {
    let mut group = c.benchmark_group("store_eviction");
    group.throughput(Throughput::Elements(100_000));
    group.bench_function("insert_100k_into_10k_cap", |b| {
        b.iter_batched(
            || Store::<u64, u64>::new(ResourcePolicy::bounded(10_000)),
            |store| {
                for i in 0..100_000_u64 {
                    store.insert(i, i, u32::try_from(i / 1000).unwrap());
                }
                store
            },
            BatchSize::PerIteration,
        );
    });
    group.bench_function("insert_100k_unbounded", |b| {
        b.iter_batched(
            || Store::<u64, u64>::new(ResourcePolicy::UNBOUNDED),
            |store| {
                for i in 0..100_000_u64 {
                    store.insert(i, i, 0);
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
