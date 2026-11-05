# Working on Luna

Luna is a typed Discord library: a Python API on top of a Rust core. Python 3.13 (uv), Rust
2024 edition (MSRV 1.88). Task recipes are in the `justfile`; humans should read
[CONTRIBUTING.md](CONTRIBUTING.md) for setup.

## Repo map

| Path | Contents |
| --- | --- |
| `crates/luna-core` | Pure Rust: rate limiting, gateway shards, cache, snapshots, mesh, voice, Redis coordination. No Python dependency. |
| `crates/luna-db` | Pure Rust storage engine behind `luna.database` (memory, JSON, SQLite, Postgres, Scylla). |
| `crates/luna-native` | PyO3 bindings only, built by maturin into `luna._native`. |
| `python/luna` | The public API. Subpackages: `runtime` (Bot), `commands`, `models`, `rest` (+ `rest/endpoints`, one module per Discord resource), `cluster`, `database`, `tasks`, `voice`, `metrics`, `jishaku`. |
| `python/luna/_native.pyi` | Hand-written stub for the compiled module. |
| `tests/` | pytest suite, one `test_<area>.py` per area; `fakes.py` holds the loopback Discord server. |
| `crates/<crate>/tests/` | Rust integration tests. |
| `bench/` | Library comparison benchmark (standalone scripts, a bun fake gateway). |
| `examples/` | Runnable example bots; type-checked with the package. |
| `docs/` | Sphinx + MyST sources. `docs/_discord-api-docs/` is a mirror of Discord's docs; never edit it. |
| `scripts/` | Repo maintenance scripts (`check_docs.py` regenerates `docs/coverage.md`). |

## The Python/Rust boundary

- Logic belongs in `luna-core` or `luna-db`, where `cargo test` covers it without Python.
- `luna-native` only converts types and wraps core objects in `#[pyclass]`/`#[pyfunction]`.
  Every new class or function must be registered in `crates/luna-native/src/lib.rs`.
- When a native signature changes, update `python/luna/_native.pyi` in the same commit.
  basedpyright only sees the stub, so a stale stub type-checks but fails at runtime.
- `luna._native` is private. Users import from `luna.<subpackage>`; re-export from there.
- Native exceptions subclass `LunaNativeError` and are re-exported from `luna.errors`, which
  also turns the native `DatabaseError` into typed errors.
- `luna-core` features `redis` and `voice` are on by default; `voice` pulls in songbird and
  libopus, which is built from C with CMake.

## Building the native extension

`uv sync` (or `just setup`) builds `luna._native` with the release profile (fat LTO, one
codegen unit). `[tool.uv] cache-keys` in `pyproject.toml` makes `uv run` rebuild it whenever a
`.rs` file, a `Cargo.toml`, `Cargo.lock` or `pyproject.toml` changes, so the first `uv run ...`
after such an edit rebuilds first: about 8 minutes in release after a Rust change, about 40
seconds in the dev profile. Python-only edits never rebuild. Cold builds take far longer; use
a generous timeout and do not start a second build in the same checkout meanwhile.

- `just test-debug [pytest args]`: runs pytest on a dev-profile build, rebuilding it in
  under a minute after a Rust edit. Use it while iterating on Rust; run `just test` before committing.
- `just build` / `just build-debug`: force a release / dev rebuild.
- Do not call `maturin develop` directly: uv does not recognize that install, and the next
  `uv run` replaces it with a release build. The recipes pass the profile through
  `uv ... -C build-args=--profile=dev` instead, and every uv command must repeat that flag,
  because uv also rebuilds when the build settings differ from the installed ones.
- Switching between `just test` and `just test-debug` therefore rebuilds each time.

## Checks

Run `just check` before committing; it runs, in order:

| Recipe | Command |
| --- | --- |
| `lint` | `uv run ruff check .` |
| `fmt-check` | `uv run ruff format --check` on the Python directories |
| `types` | `uv run basedpyright` (covers `python`, `tests`, `examples`) |
| `test` | `uv run pytest -q` |
| `clippy` | `cargo clippy --workspace --all-targets -- -D warnings` |
| `test-rust` | `cargo test -p luna-core -p luna-db` |

Single pieces: `just test -k rest`, `just fmt`. Postgres/Scylla tests are skipped unless
`LUNA_TEST_POSTGRES` / `LUNA_TEST_SCYLLA` hold a connection URL (both pytest and
`crates/luna-db/tests/conformance.rs`).

## Strictness rules and how to satisfy them

ruff runs with `select = ["ALL"]`; basedpyright with `typeCheckingMode = "all"`. Ignored rules
and per-file ignores are listed in `pyproject.toml`, each with a reason.

- **No `Any`**, explicit or inferred (`reportAny`, `reportExplicitAny`). Type JSON as
  `object` and narrow, or decode into msgspec structs.
- **Unused call results are errors** (`reportUnusedCallResult`): write `_ = await ctx.send(...)`.
- **Overrides need `@override`** (`reportImplicitOverride`), from `typing`.
- **Typed default factories**: `field(default_factory=list[int])`, not `list`.
- **Ignores must name the rule**: `# pyright: ignore[reportPrivateUsage]`, `# noqa: S102`,
  and an ignore that stops being needed is itself an error.
- Annotations stay importable at runtime (TC001-TC003 are off) because msgspec and
  dataclasses read them.
- Error messages are inline literals (EM101/EM102/TRY003 are off).
- Tests are plain functions; async tests wrap their body in `asyncio.run(main())`.
- Rust: `unsafe_code = "forbid"` in every crate; `luna-core` and `luna-db` enable clippy
  `pedantic`. Clippy warnings fail `just check`.
- Comments explain why, not what. No em dashes in docs or comments.

## Where new code goes

- A new REST endpoint: a method in the matching `python/luna/rest/endpoints/<resource>.py`,
  its payload struct in `python/luna/models`, a test in `tests/test_rest_endpoints.py`.
- New Discord data: a msgspec model in `python/luna/models/<resource>.py`.
- New Rust behaviour: `luna-core` or `luna-db` with a Rust test, then a thin binding.
- New dependencies need a stated reason in the commit or PR.

## Commits

Conventional commits with a scope, as in `git log`: `feat(jishaku): ...`, `fix(rest): ...`,
`docs: ...`, `chore(tooling): ...`. One logical change per commit.
