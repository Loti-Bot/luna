# Developer tasks. `just` lists them; `just check` runs everything CI runs.
# Each recipe is a single command so the same text works in PowerShell and POSIX shells.

set windows-shell := ["powershell.exe", "-NoLogo", "-NoProfile", "-NonInteractive", "-Command"]

# Python paths ruff formats. README.md and docs/*.md are left out on purpose: ruff would
# also reformat their code samples, which are aligned by hand.
py := "python tests bench examples scripts docs/conf.py"

# Passed to maturin through uv. uv records build settings with the install, so every uv
# command must repeat them or uv rebuilds luna._native with the release profile.
debug := "-C build-args=--profile=dev"

# List the recipes.
default:
    @{{ replace(just_executable(), '\', '/') }} --list --unsorted

# Create .venv, install dev dependencies and build the native extension (release).
setup:
    uv sync

# Force a rebuild of luna._native with the release profile (fat LTO: slow to build, fast to run).
build:
    uv sync --reinstall-package luna

# Force a rebuild of luna._native with the dev profile: far faster to build, slower to run.
build-debug:
    uv sync --reinstall-package luna {{ debug }}

# Python tests on a release build. Extra arguments go to pytest: `just test -k rest -x`.
test *args:
    uv run pytest -q {{ args }}

# Python tests on a dev-profile build, rebuilt in seconds after a Rust edit.
test-debug *args:
    uv run {{ debug }} pytest -q {{ args }}

# Rust tests for the pure crates (luna-native has none; it is covered through pytest).
test-rust *args:
    cargo test -p luna-core -p luna-db {{ args }}

# Lint Python with ruff.
lint:
    uv run ruff check .

# Lint Rust with clippy, warnings as errors.
clippy:
    cargo clippy --workspace --all-targets -- -D warnings

# Format Python in place.
fmt:
    uv run ruff format {{ py }}

# Fail if any Python file is not formatted.
fmt-check:
    uv run ruff format --check {{ py }}

# Format Rust in place.
fmt-rust:
    cargo fmt --all

# Fail if any Rust file is not formatted.
fmt-check-rust:
    cargo fmt --all --check

# Type-check python/, tests/ and examples/ with basedpyright.
types:
    uv run basedpyright

# Everything CI runs, cheapest first so a lint error fails fast.
check: lint fmt-check types test fmt-check-rust clippy test-rust

# Write the gateway frames the benchmarks replay into bench/out/frames (once per scenario).
bench-gen *scenarios:
    uv run python bench/gen.py {{ scenarios }}

# Run the library comparison: `just bench messages --reps 1`. Needs bun and the bench/.venv-* envs.
bench *args:
    uv run python bench/run.py {{ args }}

# Build the Sphinx docs into target/docs (already git-ignored).
docs:
    uv run --with-requirements docs/requirements.txt sphinx-build -b html docs target/docs
