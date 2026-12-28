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
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    logging::register(module)?;
    errors::register(module)?;
    module.add_class::<rest::RestClient>()?;
    module.add_class::<rest::RestResponse>()?;
    module.add_class::<rest::RestStats>()?;
    module.add_class::<cache::ResourcePolicy>()?;
    module.add_class::<cache::CachePolicy>()?;
    module.add_class::<cache::Cache>()?;
    module.add_class::<cache::StoreStats>()?;
    module.add_class::<cache::User>()?;
    module.add_class::<cache::Guild>()?;
    module.add_class::<cache::Channel>()?;
    module.add_class::<cache::Overwrite>()?;
    module.add_class::<cache::Role>()?;
    module.add_class::<cache::Emoji>()?;
    module.add_class::<cache::Member>()?;
    module.add_class::<cache::Message>()?;
    module.add_class::<cache::VoiceState>()?;
    module.add_class::<database::DatabaseEngine>()?;
    module.add_class::<database::DatabaseSession>()?;
    module.add_class::<gateway::SessionState>()?;
    module.add_class::<gateway::GatewayEvent>()?;
    module.add_class::<gateway::ShardInfo>()?;
    module.add_class::<gateway::ShardManager>()?;
    module.add_class::<mesh::MeshNode>()?;
    module.add_class::<mesh::MeshMessage>()?;
    module.add_class::<redis::RedisStore>()?;
    module.add_class::<snapshot::SnapshotInfo>()?;
    module.add_class::<voice::VoiceCall>()?;
    module.add_class::<voice::Track>()?;
    module.add_class::<voice::VoiceListener>()?;
    module.add_function(wrap_pyfunction!(snapshot::save_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(snapshot::load_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(snapshot::encode_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(snapshot::decode_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(plan_clusters, module)?)?;
    module.add_function(wrap_pyfunction!(shard_for_guild, module)?)?;
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    // Lets `luna doctor` flag a debug build, which is several times slower than release.
    module.add("__build_profile__", if cfg!(debug_assertions) { "debug" } else { "release" })?;
    Ok(())
}
