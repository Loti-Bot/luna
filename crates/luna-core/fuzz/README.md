# luna-core fuzz targets

One libFuzzer target per parser that reads bytes from the network or disk:

| Target | Parser | Input layout |
| --- | --- | --- |
| `inflate_zlib` | `gateway::inflate::Inflater` | limit selector, frame length - 1, stream |
| `inflate_zstd` | `gateway::inflate::ZstdInflater` | limit selector, message length - 1, stream |
| `close_code` | `gateway::close` | big-endian `u16` |
| `cache_wire` | `Cache::apply` and `cache::wire` | event selector, JSON |
| `mesh_frame` | `mesh::frame::read`, checked against `encode` | `max_frame` selector, stream |
| `mesh_handshake` | `mesh::handshake::{accept, dial}` | role bit, peer bytes |
| `snapshot` | `snapshot::decode`, then `Cache::restore` | mode bits, file or bare payload |
| `ratelimit_headers` | `ratelimit::bucket::BucketHeaders::parse` | newline-separated header values |

`seeds/` holds a small corpus written by the real encoders. Regenerate it after a format change:

```sh
cargo run --release --bin seeds
```

## Running

With [cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz) and a nightly toolchain, from this
directory:

```sh
cargo +nightly fuzz run mesh_frame corpus/mesh_frame seeds/mesh_frame -- -max_total_time=300 -malloc_limit_mb=64
```

`corpus/` is the writable working corpus and is not tracked. `-malloc_limit_mb` turns any single
allocation above the limit into a crash, which is how a length field that is trusted before the
bytes arrive shows up.

On Windows, libFuzzer only links together with AddressSanitizer, which is cargo-fuzz's default.
Run with the MSVC toolset's `bin/HostX64/x64` directory on `PATH` so the ASan runtime DLL loads.
