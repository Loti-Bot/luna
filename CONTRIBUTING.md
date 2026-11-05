# Contributing to Luna

Luna is a Python package (`python/luna`) with a Rust extension (`crates/`). You need both
toolchains to work on either half, because the Python tests import the compiled `luna._native`.
[AGENTS.md](AGENTS.md) has the repo map, where new code goes and the lint rules in detail.

## Prerequisites

| Tool | Version | Why |
| --- | --- | --- |
| [uv](https://docs.astral.sh/uv/getting-started/installation/) | recent | Installs Python 3.13, the dev tools and builds the extension. |
| [Rust](https://rustup.rs) via rustup | 1.88 or newer | Compiles `crates/`. |
| C compiler and CMake | CMake newer than your Visual Studio | Builds the bundled Opus codec for voice support. |
| [just](https://just.systems) | any | Task runner. Optional: `uvx --from rust-just just <recipe>` works without installing it. |

### Windows

1. Install Visual Studio Build Tools with the "Desktop development with C++" workload (MSVC
   and the Windows SDK). Rust's MSVC target needs it.
2. `winget install astral-sh.uv Rustlang.Rustup Kitware.CMake Casey.Just`
3. Open a new PowerShell so the tools are on `PATH`.

The recipes run in Windows PowerShell; no WSL or Git Bash needed.

### macOS

```sh
xcode-select --install
brew install uv cmake just opus
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
```

With `opus` from Homebrew the build links it instead of compiling the bundled copy.

### Linux

```sh
# Debian/Ubuntu; use your distribution's equivalents elsewhere.
sudo apt install build-essential cmake pkg-config libopus-dev
curl -LsSf https://astral.sh/uv/install.sh | sh
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
cargo install just   # or your package manager's just
```

`libopus-dev` and `pkg-config` let the build link the system Opus and skip CMake.

## First build

```sh
git clone <repo> luna && cd luna
just setup        # = uv sync: creates .venv, installs dev tools, builds luna._native
just check        # everything CI runs
uvx pre-commit install   # optional: ruff and whitespace checks on every commit
```

The first `just setup` is slow: it compiles every Rust dependency, then optimizes the whole
extension in one fat-LTO, single-codegen-unit step. Later builds reuse `target/`, but any Rust
change reruns that last step. Measured on a 2026 Windows desktop:

| Build | Time |
| --- | --- |
| Release, after editing one `.rs` file (`just test`, `uv run`) | about 8 minutes |
| Dev profile, after editing one `.rs` file (`just test-debug`) | about 40 seconds |
| Release, after editing only `pyproject.toml` | under a minute (no recompilation) |

### When the extension rebuilds

`[tool.uv] cache-keys` in `pyproject.toml` lists `pyproject.toml`, `Cargo.toml`, `Cargo.lock`
and every `crates/**/*.rs` and `crates/**/Cargo.toml`. When any of them changes, the next
`uv run` (and so every `just` recipe that uses it) rebuilds `luna._native` in release mode
before running your command. That includes edits to the ruff or basedpyright settings in
`pyproject.toml`; with no Rust changes the rebuild only repackages (under a minute). Editing
Python files never triggers a rebuild.

While iterating on Rust, use `just test-debug` (same arguments as `just test`). It builds
with the dev profile, which compiles far faster and runs slower: fine for tests, wrong for
benchmarks. uv remembers which profile is installed, so switching between `just test` and
`just test-debug` rebuilds; stay on one while you iterate. `just build` and
`just build-debug` force a rebuild without running anything. For Rust logic that does not
touch the bindings, `just test-rust` skips Python entirely.

## Checks

| Recipe | What it runs |
| --- | --- |
| `just lint` | ruff with every rule enabled (`select = ["ALL"]`) |
| `just fmt` / `just fmt-check` | ruff formatter |
| `just types` | basedpyright in `all` mode: no `Any`, no unused call results |
| `just test` | pytest; pass arguments through: `just test -k cache -x` |
| `just test-debug` | pytest on a dev-profile build of the extension |
| `just clippy` | clippy on the workspace, warnings are errors |
| `just test-rust` | `cargo test` for `luna-core` and `luna-db` |
| `just check` | all of the above |
| `just docs` | builds the Sphinx site into `target/docs` |
| `just bench-gen`, `just bench` | the benchmark comparison (needs bun and `bench/.venv-*`) |

Postgres and Scylla tests run only when `LUNA_TEST_POSTGRES` or `LUNA_TEST_SCYLLA` hold a
connection URL. Without them those tests are skipped, which is normal locally.

## Pull requests

- Run `just check` and say in the PR if anything was skipped and why.
- One logical change per PR, with tests next to what they cover (`tests/test_<area>.py`,
  `crates/<crate>/tests/`).
- Commit messages follow conventional commits with a scope: `feat(rest): ...`,
  `fix(cache): ...`, `docs: ...`.
- If you change a native signature, update `python/luna/_native.pyi` in the same commit.
- New dependencies need a reason in the PR description.
- Avoid `# noqa` and `# pyright: ignore`; when one is unavoidable, name the rule and say why.

## Troubleshooting

**`CMake Error: Could not create named generator Visual Studio 18 2026`** (Windows). Your CMake
predates Visual Studio 2026. Install a current CMake (`winget install Kitware.CMake`) and make
sure it comes before others on `PATH` (Strawberry Perl ships an old one), or keep the old CMake
and point it at an installed Visual Studio 2022:

```powershell
$env:CMAKE_GENERATOR = "Visual Studio 17 2022"; uv sync
```

**`test_tls_mesh_and_link_with_ip_certificates` fails with `Can't open "Z:/extlib/.../openssl.cnf"`**
(Windows). The test runs the first `openssl` on `PATH`, and Strawberry Perl's copy points at a
config file that does not exist. Put Git's OpenSSL (`C:\Program Files\Git\usr\bin`) ahead of
Strawberry on `PATH`, or set `OPENSSL_CONF` to any existing, possibly empty, file.

**`Failed to spawn: ruff`** from pre-commit. The hooks use the ruff in `.venv`; run
`just setup` first.
