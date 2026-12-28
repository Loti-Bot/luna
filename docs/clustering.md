# Clustering, restarts and the mesh

A bot can run as one process, as several clusters under `luna-supervisor` on one host, or as
clusters spread over several hosts with `luna-node`. In every case the same bot code runs, and
clusters talk to each other directly over the mesh.

## Restarts and snapshots

```{literalinclude} snippets/clustering.py
:language: python
:start-after: "# [docs:snapshot]"
:end-before: "# [/docs:snapshot]"
```

- **Session revive.** `bot.close()` with a `SnapshotConfig` or Redis configured freezes the
  shards without ending their sessions and saves them with exact sequence numbers. The next start
  within `max_session_age` resumes instead of identifying; Discord replays what was missed.
- **Cache survives restarts.** Snapshots (a versioned, checksummed binary file, or a Redis key
  with `redis_key=`) are written every `interval` seconds and on shutdown. Periodic snapshots
  hold only the cache: resuming from an older sequence number would replay events the bot
  already handled.
- **Signed snapshots.** Give `SnapshotConfig(key=...)` at least 32 secret bytes and snapshots are
  signed with HMAC-SHA256: unsigned or tampered snapshots, from a file or Redis, are then
  ignored. Without a key, whoever can write the snapshot decides what the cache starts with.
  Independently, a session is only resumed against a Discord gateway host, so a forged snapshot
  or Redis entry cannot make a shard send the bot token elsewhere.
- **Extensions** can be reloaded in place with `bot.reload_extension("cogs.music")`; shards stay
  connected.

With Redis (`redis_url=...`), identify buckets and the daily session budget are shared across
processes and hosts, and frozen sessions are handed over through Redis with `GETDEL`, so two
processes can never resume the same session. `rediss://` URLs use TLS and verify the server
certificate.

## The supervisor

`luna-supervisor` runs the bot command once per cluster and splits the shards between them. It
reads commands from stdin:

```sh
luna-supervisor --clusters 4 -- python bot.py
```

- **Rolling restart to new code**: type `restart` (or send SIGHUP). For each cluster, a new
  worker boots the new code, the old worker freezes and hands over its cache and sessions, and
  the new worker resumes them. No event is lost or handled twice. If the new code fails to boot,
  the old worker keeps running.
- **Resharding**: `reshard 32`. A full new generation identifies with delivery off and fills its
  cache, then delivery switches over and the old generation shuts down. Events that arrive
  between the two switches (a few milliseconds) are dropped, not duplicated.
- `status` shows each cluster, its shards and where it runs. `health` prints the same picture as
  one line of JSON, for scripts.

Each worker learns its cluster from `LUNA_*` environment variables set by the supervisor.

### Autoscaling

```sh
luna-supervisor --autoscale --shards-per-cluster 16 -- python bot.py
```

The supervisor checks Discord's recommended shard count every 30 minutes and reshards (as
above, without a gap) when it grows, adding clusters to keep about 16 shards in each. The count
is rounded up to a multiple of `max_concurrency`. `--headroom 0.25` runs 25% above the
recommendation; `--min-shards` and `--max-shards` bound it. Shrinking is opt-in with
`--scale-down`. Scaling waits at least an hour after the previous scale, and is skipped while the
daily session-start budget couldn't cover a full re-identify. Type `scale` on stdin to check now.

From code, the same logic is `AutoScaler`:

```{literalinclude} snippets/clustering.py
:language: python
:start-after: "# [docs:autoscale]"
:end-before: "# [/docs:autoscale]"
```

### Operator commands

```{literalinclude} snippets/clustering.py
:language: python
:start-after: "# [docs:operator]"
:end-before: "# [/docs:operator]"
```

`supervisor.forward(name, args)` runs the bot's `on_supervisor_command` override in every worker
(or one, with `cluster=`) and returns each cluster's reply. A worker that raises, exits or misses
the timeout gets a failed reply.

## Clusters on several servers

The supervisor coordinates and `luna-node` runs clusters on each server. Both read the same
`LUNA_CLUSTER_SECRET`, at least 16 random characters:

```sh
# coordinator
luna-supervisor --clusters 8 --listen 0.0.0.0:7400 -- python bot.py
# every worker server
luna-node --connect coordinator.internal:7400 --capacity 4 --mesh-ports 7500-7599 -- python bot.py
```

- Each cluster goes to the node with the most free capacity (`--local-capacity N` also runs some
  on the coordinator). `status` shows where each cluster runs.
- Rolling restarts keep each cluster on its server, because the handoff snapshot is a local file.
- If a node drops off, its clusters start again on the remaining nodes after `--node-grace`
  seconds and resume the sessions they saved to Redis.
- The node only runs its own command, and the supervisor can only set `LUNA_*` variables for it.
- As a service, pass `--control /run/luna/control` to the supervisor so commands come from that
  FIFO instead of stdin.
- `--advertise HOST` on a node sets the address other clusters dial to reach its workers, for
  example its public IP when nodes are in different networks.
- Add `--tls-cert`, `--tls-key` and `--tls-ca` on both commands to encrypt the supervisor link
  and the mesh with TLS when traffic crosses an untrusted network.

## The mesh

Each worker runs a Rust mesh node, and the supervisor gives every worker the address of every
other cluster, so clusters talk directly in one hop, never through the supervisor. Each pair of
workers shares one persistent TCP link. Requests are pipelined with correlation ids, frames
queued meanwhile go out in one flush, and a slow receiver pushes back on the sender instead of
buffering without bound. Payloads are MessagePack, decoded into the type you ask for:

```{literalinclude} snippets/clustering.py
:language: python
:start-after: "# [docs:mesh]"
:end-before: "# [/docs:mesh]"
```

- `request(cluster, topic, payload)` asks one cluster, `request_guild(guild_id, ...)` asks the
  cluster that owns the guild, and `broadcast` asks every cluster and returns a mapping from
  cluster id to result (or `ClusterRequestError`).
- `send` and `publish` are fire and forget, to one cluster or to all.
- `request` raises `ClusterRequestError` when the remote handler raises or the cluster is
  unreachable, and `ClusterTimeout` after `within` seconds.
- A bot running on its own is a single cluster that answers its own requests, so the same code
  works without a supervisor.

Links authenticate with a mutual HMAC-SHA256 challenge using a key derived from the cluster
secret.

## A fleet across clouds

[`examples/mesh`](https://github.com/Loti-Bot/luna/tree/main/examples/mesh) deploys a fleet like
this across AWS, DigitalOcean and Google Cloud: one coordinator running
`luna-supervisor --listen ... --control /run/luna/control`, and nodes running
`luna-node --advertise <public IP>` with two clusters each, all linked with TLS signed by the
fleet's own certificate authority. Its `deploy.py up fleet.toml --dry-run` prints every cloud
command without creating anything, `up` creates what is missing, and `down` removes what it
recorded.

The example bot shows the mesh calls in practice:

- `!clusters` gathers every cluster's region, host, shards and guild count with one `broadcast`;
- `!meshping` measures the round trip from this cluster to every other one;
- `!whereis <guild id>` asks only the cluster that owns the guild (`request_guild`);
- `!announce hello` is a `publish` that every cluster logs.

Before running something like it in production:

- **Secrets.** In the example, the Discord token, cluster secret and CA key travel in each
  server's user data, readable by anyone with access to the cloud account and by processes on the
  server through the metadata service. Fetch the token and secret from a secrets manager and issue
  certificates out of band instead.
- **Latency.** Mesh requests between clouds cost one network round trip. Keep clusters that talk
  a lot in one region.
- **Sessions.** Without Redis, a cluster that moves to another server identifies again. Add
  `redis_url` so it resumes its sessions instead.

See the example's
[README](https://github.com/Loti-Bot/luna/blob/main/examples/mesh/README.md) for the full
walkthrough.
