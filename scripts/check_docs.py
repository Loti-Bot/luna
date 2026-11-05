from __future__ import annotations

import argparse
import ast
import html
import re
import sys
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

METHODS = {"DELETE", "GET", "PATCH", "POST", "PUT"}
ROUTE_ARGUMENT_COUNT = 2
ROUTE_TAG = re.compile(
    r'<Route\b[^>]*\bmethod=["\'](DELETE|GET|PATCH|POST|PUT)["\'][^>]*>(.*?)</Route>',
    re.DOTALL,
)
MARKDOWN_LINK = re.compile(r"\[([^\]]+)\]\([^)]+\)")
PLACEHOLDER = re.compile(r"\{[^{}]+\}")
HEADING = re.compile(r"^[ \t]{0,3}#{2,6}[ \t]+(.+)$", re.MULTILINE)
EXCLUDED_ENDPOINT = re.compile(
    r"""
    \bdeprecated[ \t]+endpoints?\b
    | \(deprecated\)
    | \bthis[ \t]+(?:endpoint|route)[ \t]+is[ \t]+deprecated\b
    | \bthis[ \t]+endpoint[ \t]+has[ \t]+been[ \t]+disabled\b
    """,
    re.IGNORECASE | re.VERBOSE,
)


@dataclass(frozen=True)
class Endpoint:
    method: str
    path: str
    source: Path


@dataclass(frozen=True)
class Implementation:
    source: Path
    function: str
    line: int


@dataclass
class Arguments(argparse.Namespace):
    source: Path | None = None
    code: Path = Path("python/luna")
    output: Path = Path("docs/coverage.md")


def normalize_path(path: str) -> str:
    path = path.replace(r"\{", "{").replace(r"\}", "}")
    path = PLACEHOLDER.sub("{}", path)
    return path.rstrip("/") or "/"


def is_excluded_endpoint(content: str, route: re.Match[str]) -> bool:
    preceding_headings = list(HEADING.finditer(content, 0, route.start()))
    heading = preceding_headings[-1].group(1) if preceding_headings else ""
    next_heading = HEADING.search(content, route.end())
    section_end = next_heading.start() if next_heading else len(content)
    return bool(EXCLUDED_ENDPOINT.search(heading) or EXCLUDED_ENDPOINT.search(content[route.end() : section_end]))


def read_endpoints(source_root: Path) -> tuple[list[Endpoint], int]:
    endpoints: dict[tuple[str, str], Endpoint] = {}
    excluded: set[tuple[str, str]] = set()
    for source in sorted(source_root.rglob("*.mdx")):
        content = source.read_text(encoding="utf-8")
        for match in ROUTE_TAG.finditer(content):
            path = MARKDOWN_LINK.sub(r"\1", match.group(2))
            path = html.unescape(path).replace(r"\{", "{").replace(r"\}", "}")
            path = re.sub(r"\s+", "", path)
            if path.startswith("/"):
                endpoint = Endpoint(match.group(1), normalize_path(path), source)
                key = (endpoint.method, endpoint.path)
                if is_excluded_endpoint(content, match):
                    excluded.add(key)
                else:
                    _ = endpoints.setdefault(key, endpoint)
    excluded.difference_update(endpoints)
    active_endpoints = sorted(
        endpoints.values(),
        key=lambda endpoint: (endpoint.source, endpoint.method, endpoint.path),
    )
    return active_endpoints, len(excluded)


class RouteVisitor:
    def __init__(self) -> None:
        self.functions: list[tuple[str, int]] = []
        self.routes: list[tuple[str | None, str, str, int]] = []
        self.helper_methods: dict[str, set[str]] = defaultdict(set)

    def _record_call(self, node: ast.Call) -> None:
        self._record_route(node)
        if not isinstance(node.func, ast.Name) or not node.args:
            return
        method = node.args[0]
        if isinstance(method, ast.Constant) and isinstance(method.value, str):
            self.helper_methods[node.func.id].add(method.value.upper())

    def _record_route(self, node: ast.Call) -> None:
        if (
            not isinstance(node.func, ast.Attribute)
            or node.func.attr != "of"
            or not isinstance(node.func.value, ast.Name)
            or node.func.value.id != "Route"
            or len(node.args) < ROUTE_ARGUMENT_COUNT
        ):
            return
        method = node.args[0]
        path = node.args[1]
        if not isinstance(path, ast.Constant) or not isinstance(path.value, str):
            return
        function, line = self.functions[-1] if self.functions else ("", node.lineno)
        if isinstance(method, ast.Constant) and isinstance(method.value, str):
            self.routes.append((method.value.upper(), path.value, function, line))
        elif isinstance(method, ast.Name):
            self.routes.append((None, path.value, function, line))

    def visit(self, node: ast.AST) -> None:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            self.functions.append((node.name, node.lineno))

        if isinstance(node, ast.Call):
            self._record_call(node)

        for child in ast.iter_child_nodes(node):
            self.visit(child)
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            del self.functions[-1]


def read_implementations(source_root: Path) -> dict[tuple[str, str], Implementation]:
    implementations: dict[tuple[str, str], Implementation] = {}
    for source in sorted(source_root.rglob("*.py")):
        tree = ast.parse(source.read_text(encoding="utf-8"), filename=str(source))
        visitor = RouteVisitor()
        visitor.visit(tree)
        for method, path, function, line in visitor.routes:
            methods = {method} if method is not None else visitor.helper_methods.get(function, set())
            for resolved_method in methods & METHODS:
                _ = implementations.setdefault(
                    (resolved_method, normalize_path(path)),
                    Implementation(source, function, line),
                )
    return implementations


def render_coverage(
    endpoints: list[Endpoint],
    implementations: dict[tuple[str, str], Implementation],
    source_root: Path,
    excluded_count: int,
) -> str:
    groups: dict[Path, list[Endpoint]] = defaultdict(list)
    for endpoint in endpoints:
        groups[endpoint.source].append(endpoint)

    implemented = sum((endpoint.method, endpoint.path) in implementations for endpoint in endpoints)
    lines = [
        "# Discord API coverage",
        "",
        "<!-- Generated by `scripts/check_docs.py`. Do not edit by hand. -->",
        "",
        f"Luna has typed wrappers for **{implemented} of {len(endpoints)}** documented HTTP endpoints.",
        f"{excluded_count} explicitly deprecated or disabled endpoints are excluded.",
        "This counts explicit typed `Route.of(...)` calls, not requests made through `HTTPClient.raw`.",
        "",
        "Routes are extracted from the mirrored Discord API docs. Follow the Discord link for the current",
        "reference, or the source link to inspect the exact mirrored page used for this report.",
        "",
    ]
    for source, source_endpoints in sorted(groups.items()):
        relative = source.relative_to(source_root).as_posix()
        discord_path = f"developers/{relative.removesuffix('.mdx')}"
        # Relative to coverage.md at the docs root: Read the Docs serves pages under /en/<version>/,
        # so an absolute /_static/ path would point outside the build.
        mirrored_path = f"_static/developers/{relative}"
        lines.extend(
            [
                f"## [{source.stem.replace('-', ' ').title()}](https://docs.discord.com/{discord_path})",
                "",
                f'<a href="{mirrored_path}">Mirrored source</a>',
                "",
                "| Supported | Method | Endpoint | Luna implementation |",
                "| --- | --- | --- | --- |",
            ],
        )
        for endpoint in sorted(source_endpoints, key=lambda item: (item.method, item.path)):
            implementation = implementations.get((endpoint.method, endpoint.path))
            if implementation is None:
                implementation_link = "-"
                supported = "no"
            else:
                code_path = implementation.source.as_posix()
                implementation_link = (
                    f"[`{implementation.function}`]"
                    f"(https://github.com/Loti-Bot/luna/blob/main/{code_path}#L{implementation.line})"
                )
                supported = "yes"
            lines.append(
                f"| {supported} | `{endpoint.method}` | `{endpoint.path}` | {implementation_link} |",
            )
        lines.append("")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare Luna's typed REST routes to Discord's API docs.")
    _ = parser.add_argument("--source", type=Path, required=True, help="Mirrored Discord developers/ directory.")
    _ = parser.add_argument("--code", type=Path, help="Luna Python package directory.")
    _ = parser.add_argument("--output", type=Path)
    args = parser.parse_args(namespace=Arguments())
    assert args.source is not None

    endpoints, excluded_count = read_endpoints(args.source)
    if not endpoints:
        parser.error(f"No HTTP endpoints found under {args.source}")
    implementations = read_implementations(args.code)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    _ = args.output.write_text(
        render_coverage(endpoints, implementations, args.source, excluded_count),
        encoding="utf-8",
    )
    implemented = sum((endpoint.method, endpoint.path) in implementations for endpoint in endpoints)
    _ = sys.stdout.write(
        f"Wrote {args.output}: {implemented}/{len(endpoints)} documented endpoints have typed wrappers.\n",
    )


if __name__ == "__main__":
    main()
