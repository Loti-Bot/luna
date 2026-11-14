//! `luna._native`: the compiled half of Luna. The typed public API is the `luna` package.

mod cache;
mod database;
mod errors;
mod gateway;
mod logging;
mod mesh;
mod redis;
mod rest;
mod snapshot;
mod voice;

use pyo3::prelude::*;

#[pyfunction]
fn plan_clusters(total_shards: u32, clusters: u32, max_concurrency: u32) -> Vec<Vec<u32>> {
    luna_core::cluster::plan(total_shards, clusters, max_concurrency)
}

#[pyfunction]
fn shard_for_guild(guild_id: u64, shard_count: u32) -> u32 {
    luna_core::gateway::shard_for_guild(guild_id, shard_count)
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    logging::register(m)?;
    errors::register(m)?;
    m.add_class::<rest::RestClient>()?;
    m.add_class::<rest::RestResponse>()?;
    m.add_class::<rest::RestStats>()?;
    m.add_class::<cache::ResourcePolicy>()?;
    m.add_class::<cache::CachePolicy>()?;
    m.add_class::<cache::Cache>()?;
    m.add_class::<cache::StoreStats>()?;
    m.add_class::<cache::User>()?;
    m.add_class::<cache::Guild>()?;
    m.add_class::<cache::Channel>()?;
    m.add_class::<cache::Overwrite>()?;
    m.add_class::<cache::Role>()?;
    m.add_class::<cache::Emoji>()?;
    m.add_class::<cache::Member>()?;
    m.add_class::<cache::Message>()?;
    m.add_class::<cache::VoiceState>()?;
    m.add_class::<database::DatabaseEngine>()?;
    m.add_class::<database::DatabaseSession>()?;
    m.add_class::<gateway::SessionState>()?;
    m.add_class::<gateway::GatewayEvent>()?;
    m.add_class::<gateway::ShardInfo>()?;
    m.add_class::<gateway::ShardManager>()?;
    m.add_class::<mesh::MeshNode>()?;
    m.add_class::<mesh::MeshMessage>()?;
    m.add_class::<redis::RedisStore>()?;
    m.add_class::<snapshot::SnapshotInfo>()?;
    m.add_class::<voice::VoiceCall>()?;
    m.add_class::<voice::Track>()?;
    m.add_class::<voice::VoiceListener>()?;
    m.add_function(wrap_pyfunction!(snapshot::save_snapshot, m)?)?;
    m.add_function(wrap_pyfunction!(snapshot::load_snapshot, m)?)?;
    m.add_function(wrap_pyfunction!(snapshot::encode_snapshot, m)?)?;
    m.add_function(wrap_pyfunction!(snapshot::decode_snapshot, m)?)?;
    m.add_function(wrap_pyfunction!(plan_clusters, m)?)?;
    m.add_function(wrap_pyfunction!(shard_for_guild, m)?)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    // Lets `luna doctor` flag a debug build, which is several times slower than release.
    m.add("__build_profile__", if cfg!(debug_assertions) { "debug" } else { "release" })?;
    Ok(())
}
