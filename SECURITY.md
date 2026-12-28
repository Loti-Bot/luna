# Security policy

## Reporting a vulnerability

Please don't open a public issue. Report it privately through
[GitHub security advisories](https://github.com/Loti-Bot/luna/security/advisories/new) with:

- the commit or version you tested
- what an attacker needs, and what they gain
- steps or code that reproduce it

Leave real bot tokens and user data out of the report. If a token has leaked, reset it in the
Discord Developer Portal first.

## Supported versions

Nothing has been released yet, so fixes land on `main`.

## Dependencies

The [supply chain audit](.github/workflows/audit.yml) checks the Rust and Python lockfiles every week
and whenever they change. [`deny.toml`](deny.toml) lists each accepted advisory with its reason.
