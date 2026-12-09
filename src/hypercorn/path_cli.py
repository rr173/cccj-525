"""Command line client for the Hypercorn UDS listen-path-set control socket.

The on-call operator submits the *complete* target collection of Unix domain
socket paths in a single operation and prints the operation result together
with the set actually effective in the running Hypercorn process.

Examples::

    hypercorn-path --socket /run/hypercorn/path-control.sock status --json
    hypercorn-path --socket ... apply /run/shared.sock /run/new-a.sock /run/new-b.sock
    hypercorn-path apply --file target-paths.txt
    PATH_CONTROL_SOCKET=/tmp/hypercorn-uds-switch/control.sock ./ctl.sh apply \
        /tmp/hypercorn-uds-switch/shared.sock /tmp/hypercorn-uds-switch/new-a.sock

The socket path can also be supplied via the ``HYPERCORN_PATH_CONTROL_SOCKET``
(or ``PATH_CONTROL_SOCKET`` / ``UDS_PATH_CONTROL_SOCKET``) environment variable.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import socket
import sys
from typing import Any

DEFAULT_SOCKET_ENVS = (
    "HYPERCORN_PATH_CONTROL_SOCKET",
    "HYPERCORN_UDS_PATH_CONTROL_SOCKET",
    "PATH_CONTROL_SOCKET",
    "UDS_PATH_CONTROL_SOCKET",
    "UDS_CONTROL_SOCKET",
    "LISTEN_PATH_CONTROL_SOCKET",
)
_SOCKET_HELP = (
    "Path to the UDS path-set control Unix socket (or $" + " / $".join(DEFAULT_SOCKET_ENVS) + ")."
)


class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str, timeout: float = 60.0) -> None:
        super().__init__("hypercorn-path-control", timeout=timeout)
        self._unix_socket_path = socket_path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._unix_socket_path)
        self.sock = sock


def control_request(
    socket_path: str,
    method: str,
    path: str,
    body: bytes | None = None,
    *,
    timeout: float = 60.0,
) -> tuple[int, dict[str, Any]]:
    """Perform one HTTP/JSON request over the control Unix socket."""
    connection = UnixHTTPConnection(socket_path, timeout=timeout)
    try:
        headers = {"Accept": "application/json"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        connection.request(method, path, body=body, headers=headers)
        response = connection.getresponse()
        raw = response.read()
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else {}
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise RuntimeError(f"Control socket returned invalid JSON: {raw!r}") from error
        return response.status, payload
    finally:
        connection.close()


def _default_socket() -> str | None:
    for name in DEFAULT_SOCKET_ENVS:
        value = os.environ.get(name)
        if value:
            return value
    return None


def _read_paths_file(path: str) -> list[str]:
    if path == "-":
        text = sys.stdin.read()
    else:
        with open(path, "r", encoding="utf-8") as handle:
            text = handle.read()
    text = text.strip()
    if not text:
        return []
    # A JSON array / object ("paths": [...]) is accepted in addition to a
    # plain one-path-per-line list.
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return [
            line.strip()
            for line in text.splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        ]
    if isinstance(parsed, list):
        return [str(item) for item in parsed if item is not None]
    if isinstance(parsed, dict):
        for key in ("paths", "target_paths", "target", "listen", "bind"):
            value = parsed.get(key)
            if isinstance(value, list):
                return [str(item) for item in value if item is not None]
            if isinstance(value, str):
                return [value]
    return []


def _collect_target(args: argparse.Namespace) -> list[str]:
    raw: list[str] = list(getattr(args, "paths", []) or [])
    if getattr(args, "paths_option", None):
        raw.append(args.paths_option)
    if getattr(args, "file", None):
        raw.extend(_read_paths_file(args.file))
    # The server's normalize_target understands the same splittings and
    # unix: prefixes; send the raw tokens and let it canonicalize/dedupe.
    return raw


def _print_status(payload: dict[str, Any], as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, indent=2, sort_keys=True))
        return
    effective = payload.get("effective_paths") or payload.get("current_paths") or []
    print(f"effective listen path set ({len(effective)}):")
    for path in effective:
        print(f"  * {path}")
    paths = payload.get("paths") or []
    if paths:
        width = max((len(str(item.get("path", "?"))) for item in paths), default=10)
        print()
        print(f"{'PATH':<{width}}  {'STATE':<8} {'CONNS':>5}  INITIAL")
        for item in paths:
            print(
                f"{str(item.get('path', '?')):<{width}}  "
                f"{str(item.get('state', '?')):<8} "
                f"{int(item.get('connections', 0) or 0):>5}  "
                f"{'yes' if item.get('initial') else 'no'}"
            )
    last = payload.get("last_operation")
    if last:
        print()
        print(
            f"last operation #{last.get('operation_id')}: "
            f"added={last.get('added')} removed={last.get('removed')} "
            f"retained={last.get('retained')}"
        )


def _print_apply_result(payload: dict[str, Any], as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, indent=2, sort_keys=True))
        return
    operation_id = payload.get("operation_id")
    print(f"path set apply succeeded (operation #{operation_id}, changed={payload.get('changed')})")
    retained = set(payload.get("retained") or [])
    added = set(payload.get("added") or [])
    removed = payload.get("removed") or []
    print("effective target set:")
    for path in payload.get("effective") or payload.get("effective_paths") or []:
        if path in added:
            marker = "+"
            note = "new listener established"
        elif path in retained:
            marker = "="
            note = "shared path kept (listener untouched)"
        else:
            marker = "*"
            note = "active"
        print(f"  {marker} {path}  # {note}")
    for path in removed:
        print(f"  - {path}  # retired: listening socket closed and pathname released for binding")
    for warning in payload.get("warnings") or []:
        print(f"warning: {warning}", file=sys.stderr)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="hypercorn-path",
        description=(
            "Submit and inspect the complete Unix-domain-socket listen path set "
            "of a running Hypercorn process."
        ),
    )
    parser.add_argument(
        "--socket",
        default=_default_socket(),
        help=_SOCKET_HELP,
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    status_parser = subparsers.add_parser(
        "status",
        aliases=["list", "ls", "show", "paths", "inspect"],
        help="Show the currently effective UDS listen path set.",
    )
    status_parser.add_argument("--socket", default=argparse.SUPPRESS, help=_SOCKET_HELP)
    status_parser.add_argument("--json", action="store_true", help="Print machine-readable JSON.")
    status_parser.set_defaults(action="status")

    apply_parser = subparsers.add_parser(
        "apply",
        aliases=["set", "switch", "migrate", "replace", "update", "submit"],
        help="Submit the complete target listen-path set in one atomic operation.",
    )
    apply_parser.add_argument("--socket", default=argparse.SUPPRESS, help=_SOCKET_HELP)
    apply_parser.add_argument(
        "paths",
        nargs="*",
        metavar="PATH",
        help="Complete target UDS path set (absolute paths or unix:PATH specs). "
        "At least one path must be currently active (the shared path).",
    )
    apply_parser.add_argument(
        "--paths",
        dest="paths_option",
        help="Target paths as a comma/whitespace-separated string.",
    )
    apply_parser.add_argument(
        "--file",
        "-f",
        help="Read the target set from a file: one path per line, or a JSON "
        "array/object; '-' reads stdin.",
    )
    apply_parser.add_argument("--json", action="store_true", help="Print machine-readable JSON.")
    apply_parser.add_argument(
        "--timeout", type=float, default=60.0, help="Control request timeout seconds (default 60)."
    )
    apply_parser.set_defaults(action="apply")

    health_parser = subparsers.add_parser("health", help="Check the control socket is reachable.")
    health_parser.add_argument("--socket", default=argparse.SUPPRESS, help=_SOCKET_HELP)
    health_parser.add_argument("--json", action="store_true")
    health_parser.set_defaults(action="health")

    return parser


def main(sys_args: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(sys_args)

    socket_path = getattr(args, "socket", None) or _default_socket()
    if not socket_path:
        parser.error(
            "the --socket argument or one of "
            + " / ".join(DEFAULT_SOCKET_ENVS)
            + " environment variables is required"
        )

    try:
        if args.action == "health":
            status, payload = control_request(socket_path, "GET", "/healthz", timeout=10.0)
            if status == 200 and payload.get("ok"):
                if args.json:
                    print(json.dumps(payload, indent=2, sort_keys=True))
                else:
                    print(
                        f"path control OK: {payload.get('path_count', '?')} effective path(s) "
                        f"at {socket_path}"
                    )
                return 0
            print(f"path control unhealthy: HTTP {status} {payload}", file=sys.stderr)
            return 3

        if args.action == "status":
            status, payload = control_request(socket_path, "GET", "/paths", timeout=10.0)
            if status != 200 or not payload.get("ok"):
                print(f"failed to query path set status: HTTP {status} {payload}", file=sys.stderr)
                return 3
            _print_status(payload, args.json)
            return 0

        # apply
        target_tokens = _collect_target(args)
        if not target_tokens:
            parser.error(
                "apply requires the complete target path set as positional arguments, "
                "--paths, or --file"
            )
        body = json.dumps({"paths": target_tokens}).encode("utf-8")
        status, payload = control_request(
            socket_path,
            "POST",
            "/paths/apply",
            body=body,
            timeout=max(10.0, float(args.timeout)),
        )
        if status == 200 and payload.get("ok"):
            _print_apply_result(payload, args.json)
            return 0

        error = payload.get("error") or "path_apply_failed"
        message = payload.get("message") or payload
        # Machine-readable result (including the still-effective set and the
        # per-path failures) is always emitted on stdout with --json, even when
        # the operation is rejected and the exit code is non-zero, so operator
        # scripts and verifiers can parse one stream.  The human summary goes to
        # stderr.
        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True))
            print(
                f"path set apply failed ({error}); the previous set remains effective: {message}",
                file=sys.stderr,
            )
        else:
            print(
                f"path set apply failed ({error}); the previous set remains effective: {message}",
                file=sys.stderr,
            )
            if payload.get("failures"):
                for failure in payload["failures"]:
                    print(
                        f"  - {failure.get('path')}: {failure.get('reason')} "
                        f"({failure.get('message')})",
                        file=sys.stderr,
                    )
        # 4xx means the server explicitly rejected the operation (conflict,
        # validation, no retained path); 5xx/transport problems are rc 3.
        return 4 if 400 <= status < 500 else 3
    except (OSError, RuntimeError) as error:
        print(
            f"cannot communicate with path control socket {socket_path}: {error}",
            file=sys.stderr,
        )
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
