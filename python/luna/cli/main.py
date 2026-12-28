from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Callable, Sequence
from pathlib import Path

from luna._native import LunaNativeError
from luna.cli.doctor import Check, offline_checks, online_checks, render
from luna.cli.env import TokenMissingError, load_env_file, read_token
from luna.cli.loader import DEFAULT_SPEC, BotLoadError, load_bot
from luna.cli.scaffold import ScaffoldError, scaffold
from luna.cli.sync import apply, format_diff, plan
from luna.cluster.__main__ import main as supervisor_main
from luna.cluster.node import main as node_main
from luna.errors import LunaError
from luna.runtime.intents import Intents

__all__ = ("main",)

# These subcommands parse their own arguments, so argparse never sees them.
_FORWARDED: dict[str, tuple[Callable[[], None], str]] = {
    "supervisor": (supervisor_main, "run a cluster supervisor (same as luna-supervisor)"),
    "node": (node_main, "run a node agent for a remote supervisor (same as luna-node)"),
}


class _Args(argparse.Namespace):
    command: str | None = None

    directory: str = ""
    name: str | None = None
    luna_path: str | None = None

    env_file: str | None = None
    bot: str | None = None

    online: bool = False
    token_file: str | None = None
    intents: int | None = None

    action: str = "diff"
    guild: int | None = None
    check: bool = False
    base_url: str | None = None


def _out(line: str = "") -> None:
    _ = sys.stdout.write(line + "\n")


def _err(line: str) -> None:
    _ = sys.stderr.write(f"luna: {line}\n")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="luna", description="Luna's command-line tools.")
    subcommands = parser.add_subparsers(dest="command", metavar="COMMAND")

    new = subcommands.add_parser("new", help="scaffold a minimal bot project")
    _ = new.add_argument("directory", help="where to create it; must be empty or missing")
    _ = new.add_argument("--name", default=None, help="project name (default: from the directory)")
    _ = new.add_argument(
        "--luna-path", default=None, help="depend on a local luna checkout instead of the published package"
    )

    doctor = subcommands.add_parser("doctor", help="check the install, and with --online the token and application")
    _ = doctor.add_argument("--online", action="store_true", help="also check the token, intents and gateway limits")
    _ = doctor.add_argument("--token-file", default=None, help="read the token from this file instead of DISCORD_TOKEN")
    _ = doctor.add_argument("--env-file", default=None, help="load KEY=VALUE lines (e.g. .env) first")
    _ = doctor.add_argument("--api-url", dest="base_url", default=None, help="Discord API base URL, for a REST proxy")
    intents = doctor.add_mutually_exclusive_group()
    _ = intents.add_argument("--bot", default=None, help=f"compare the intents this bot requests, e.g. {DEFAULT_SPEC}")
    _ = intents.add_argument("--intents", type=int, default=None, help="compare this intents value instead")

    commands = subcommands.add_parser("commands", help="diff or sync application commands with Discord")
    _ = commands.add_argument("action", choices=("diff", "sync"))
    _ = commands.add_argument("--bot", default=DEFAULT_SPEC, help=f"MODULE[:ATTRIBUTE] (default {DEFAULT_SPEC})")
    _ = commands.add_argument("--guild", type=int, default=None, help="only this guild's commands")
    _ = commands.add_argument("--env-file", default=None, help="load KEY=VALUE lines (e.g. .env) first")
    _ = commands.add_argument("--check", action="store_true", help="diff: exit 1 when anything differs")

    for name, (_, help_text) in _FORWARDED.items():
        _ = subcommands.add_parser(name, help=help_text, add_help=False)

    return parser


def _forward(entry: Callable[[], None], prog: str, argv: Sequence[str]) -> int:
    # The cluster CLIs read sys.argv themselves.
    saved_argv = sys.argv
    sys.argv = [prog, *argv]
    try:
        entry()
    finally:
        sys.argv = saved_argv
    return 0


def _new(args: _Args) -> int:
    directory = Path(args.directory)
    written = scaffold(directory, name=args.name, luna_path=Path(args.luna_path) if args.luna_path else None)
    for path in written:
        _out(f"created {path}")

    _out()
    _out("next:")
    _out(f"  cd {directory}")
    _out("  cp .env.example .env    # then paste your bot token into .env")
    _out("  uv run --env-file .env luna doctor --online --bot bot")
    _out("  uv run --env-file .env python bot.py")
    return 0


async def _doctor(args: _Args) -> int:
    checks = offline_checks()
    if args.online:
        requested: Intents | None = Intents(args.intents) if args.intents is not None else None
        if args.bot is not None:
            requested = (await load_bot(args.bot)).intents
        token = read_token(Path(args.token_file) if args.token_file else None)
        checks += await online_checks(token, requested=requested, base_url=args.base_url)
    else:
        checks.append(Check("skip", "online", "pass --online to check the token and application"))

    for line in render(checks):
        _out(line)
    return 1 if any(check.status == "fail" for check in checks) else 0


async def _commands(args: _Args) -> int:
    bot = await load_bot(args.bot or DEFAULT_SPEC)
    try:
        # Learns the application id and runs setup_hook, where cogs add their commands. No gateway.
        await bot.prepare()
        diffs = await plan(bot, args.guild)
        for line in format_diff(diffs):
            _out(line)

        if args.action != "sync":
            return 1 if args.check and any(not diff.in_sync for diff in diffs) else 0

        synced = await apply(bot, diffs, guild_id=args.guild)
        _out(f"synced {', '.join(diff.label for diff in synced)}" if synced else "nothing to sync")
        return 0
    finally:
        await bot.close(keep_sessions=False)


def main(argv: Sequence[str] | None = None) -> int:
    args_list = list(sys.argv[1:] if argv is None else argv)
    if args_list and args_list[0] in _FORWARDED:
        entry, _ = _FORWARDED[args_list[0]]
        return _forward(entry, f"luna {args_list[0]}", args_list[1:])

    parser = _parser()
    args = parser.parse_args(args_list, namespace=_Args())
    if args.env_file is not None:
        _ = load_env_file(Path(args.env_file))

    handlers: dict[str, Callable[[], int]] = {
        "new": lambda: _new(args),
        "doctor": lambda: asyncio.run(_doctor(args)),
        "commands": lambda: asyncio.run(_commands(args)),
    }
    handler = handlers.get(args.command or "")
    if handler is None:
        parser.print_help()
        return 2

    try:
        return handler()
    except (BotLoadError, ScaffoldError, TokenMissingError, OSError) as error:
        _err(str(error))
    except (LunaError, LunaNativeError) as error:
        _err(f"{type(error).__name__}: {error}")
    return 1


def run() -> None:

    raise SystemExit(main())
