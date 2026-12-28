# Mesh bot across clouds

`bot.py` is a bot whose clusters talk to each other over the Luna mesh. `deploy.py` creates servers
for it on AWS, DigitalOcean and Google Cloud, wires them together with TLS, and removes them again.

```
             ┌──────────────────────────────┐
             │ coordinator (luna-supervisor)│  :7400, TLS + cluster secret
             └──────┬──────────┬──────────┬─┘
      control links │          │          │
          ┌─────────┴─┐  ┌─────┴─────┐  ┌─┴─────────┐
          │ AWS node  │  │ GCP node  │  │ DO node   │   luna-node, 2 clusters each
          │ c0  c1    │◄─►│ c2  c3   │◄─►│ c4  c5   │   mesh: direct worker links,
          └─────▲─────┘  └───────────┘  └─────▲─────┘   :7500-7599, TLS
                └────────────────────────────┘
```

## Try it

You need the CLIs of the clouds you use, logged in (`aws configure`, `doctl auth init`,
`gcloud auth login`), plus `openssl`.

```sh
cp examples/mesh/fleet.example.toml examples/mesh/fleet.toml   # edit regions, sizes, GCP project
export DISCORD_TOKEN=...
python examples/mesh/deploy.py up examples/mesh/fleet.toml --dry-run   # shows every command, creates nothing
python examples/mesh/deploy.py up examples/mesh/fleet.toml
python examples/mesh/deploy.py status examples/mesh/fleet.toml
```

Servers install Luna and start on their own. With `luna` left at the git source, each server builds
Luna from source, which takes several minutes. Point `luna` at a prebuilt wheel to boot in seconds.
Then in Discord:

- `!clusters`: every cluster's region, host, shards and guild count, gathered with one `broadcast`
- `!meshping`: round-trip time from this cluster to every other one, across clouds
- `!whereis <guild id>`: asks only the cluster that owns the guild (`request_guild`)
- `!rank`, `!top` and `!globaltop`: XP kept in the one database every cluster shares
- `!block <user>` and `!unblock <user>` (owner only): stop or resume a user's XP on every cluster

When you're done:

```sh
python examples/mesh/deploy.py down examples/mesh/fleet.toml
```

## What it sets up

- A firewall per cloud that opens the control port and the mesh ports. Peers must hold the cluster
  secret and speak TLS signed by the fleet's own CA, so open ports don't let anyone else in. Set
  `ssh_cidr` to also open SSH to your address.
- One small coordinator running `luna-supervisor --listen ... --control /run/luna/control`. It
  places clusters on nodes by capacity and moves them to another node if a server is lost. Send it
  commands with `echo status | sudo tee /run/luna/control`; the output lands in `journalctl -u luna`.
- Nodes running `luna-node --advertise <public IP>`, so clusters on other clouds can reach each other.
- A systemd unit per server (`luna.service`) running as an unprivileged `luna` user. Setup logs go to
  `/var/log/luna-setup.log`.

Every resource is tagged `luna-<fleet>` and recorded in `.luna-fleet/<fleet>/state.json`. Running
`up` again creates only what's missing; `down` removes what's recorded.

## Before production

- **Secrets.** The Discord token, cluster secret and CA key travel in each server's user data. Anyone
  who can read the cloud account can read them, and so can processes on the server through the
  metadata service. Servers shred their copy of the CA key after signing their own certificate. For
  production, fetch the token and secret from a secrets manager and issue certificates out of band.
- **Latency.** Mesh requests between clouds cost one network round trip, and `!meshping` shows how
  much. Keep clusters that talk a lot in one region.
- **Sessions.** Without Redis, a cluster that moves to another server identifies again. Add
  `redis_url` to `MeshBot(...)` so it resumes its sessions instead.
