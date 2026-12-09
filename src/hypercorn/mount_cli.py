"""Command line client for the Hypercorn mount version control socket.

Examples::

    hypercorn-mount --socket /run/hypercorn/mount-control.sock list
    hypercorn-mount --socket /run/hypercorn/mount-control.sock list --json
    hypercorn-mount --socket /run/hypercorn/mount-control.sock switch reports v1
    hypercorn-mount --socket ... switch /reports --version v1 --wait --json

The socket path can also be supplied with the
``HYPERCORN_MOUNT_CONTROL_SOCKET`` environment variable.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import socket
import sys
from typing import Any

DEFAULT_SOCKET_ENV = "HYPERCORN_MOUNT_CONTROL_SOCKET"
_SOCKET_HELP = f"Path to the mount control Unix socket (or ${DEFAULT_SOCKET_ENV})."


class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str, timeout: float = 60.0) -> None:
        super().__init__("hypercorn-mount-control", timeout=timeout)
        self._unix_socket_path = socket_path

    def connect(self) -> None:  # type: ignore[override]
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


def _normalize_socket(args: argparse.Namespace) -> str | None:
    return getattr(args, "socket", None) or os.environ.get(DEFAULT_SOCKET_ENV)


def _print_listing(payload: dict[str, Any], as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, indent=2, sort_keys=True))
        return
    mounts = payload.get("mounts", [])
    if not mounts:
        print("(no mounts configured)")
        return
    width = max((len(str(m.get("name", m.get("mount", "?")))) for m in mounts), default=6)
    print(f"{'MOUNT':<{width}}  {'CURRENT':<16} {'IN-FLIGHT':>9}  DRAINING  VERSIONS")
    for mount in mounts:
        name = str(mount.get("name") or mount.get("mount") or "?")
        current = str(mount.get("current_version") or "?")
        in_flight = int(mount.get("in_flight", 0) or 0)
        draining = (
            ", ".join(
                f"{g.get('version')}({g.get('in_flight', 0)} active"
                f"{', closed' if g.get('closed') else ''})"
                for g in mount.get("draining", [])
            )
            or "-"
        )
        versions = ", ".join(str(v) for v in mount.get("versions", []))
        marker = " *" if mount.get("state") == "active" else ""
        print(f"{name:<{width}}  {current:<16} {in_flight:>9}  {draining:<16}  {versions}{marker}")


def _print_switch_result(payload: dict[str, Any], as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, indent=2, sort_keys=True))
        return
    print(
        f"mount {payload.get('mount')} switched: "
        f"{payload.get('previous_version')} -> {payload.get('current_version')}"
    )
    if payload.get("wait_drain"):
        print(
            f"old generation shutdown: {payload.get('old_shutdown')}"
            + (" (drained)" if payload.get("drained") else " (drain timed out)")
        )
    else:
        print("old generation is draining in the background; use 'wait' to block on it.")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="hypercorn-mount",
        description=(
            "Inspect and switch the ASGI application versions mounted in a "
            "running Hypercorn process."
        ),
    )
    parser.add_argument(
        "--socket",
        default=os.environ.get(DEFAULT_SOCKET_ENV),
        help=f"Path to the Hypercorn mount control Unix socket " f"(or ${DEFAULT_SOCKET_ENV}).",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    list_parser = subparsers.add_parser(
        "list",
        aliases=["status", "versions", "show", "ls"],
        help="Show the version currently serving each mount.",
    )
    list_parser.add_argument("--socket", default=argparse.SUPPRESS, help=_SOCKET_HELP)
    list_parser.add_argument("--json", action="store_true", help="Print machine-readable JSON.")
    list_parser.set_defaults(action="list")

    switch_parser = subparsers.add_parser(
        "switch",
        aliases=["activate", "rollback", "swap"],
        help="Switch a mount to a configured standby version (or an application spec).",
    )
    switch_parser.add_argument("--socket", default=argparse.SUPPRESS, help=_SOCKET_HELP)
    switch_parser.add_argument(
        "mount",
        help="Mount name (e.g. 'reports') or path prefix (e.g. '/reports').",
    )
    switch_parser.add_argument(
        "version_positional",
        nargs="?",
        metavar="VERSION",
        help="Configured version label to activate, e.g. 'v1'.",
    )
    switch_parser.add_argument(
        "--version", "-v", dest="version_option", help="Configured version label to activate."
    )
    switch_parser.add_argument(
        "--application",
        "-a",
        help="Import spec (pkg.module:attr) of an application to activate instead of a "
        "registered version.",
    )
    switch_parser.add_argument("--app-version", help="Label for the ad-hoc application.")
    switch_parser.add_argument(
        "--timeout",
        type=float,
        default=None,
        help="Seconds to wait for the standby ASGI startup (default: server configured).",
    )
    switch_parser.add_argument(
        "--wait",
        action="store_true",
        help="Block until the previous generation has drained and run ASGI shutdown.",
    )
    switch_parser.add_argument(
        "--drain-timeout",
        type=float,
        default=None,
        help="Seconds to wait for old in-flight requests when --wait is used.",
    )
    switch_parser.add_argument("--json", action="store_true", help="Print machine-readable JSON.")
    switch_parser.set_defaults(action="switch")

    wait_parser = subparsers.add_parser(
        "wait",
        aliases=["drain"],
        help="Wait until background draining/shutdown of a mount (or all mounts) finishes.",
    )
    wait_parser.add_argument("--socket", default=argparse.SUPPRESS, help=_SOCKET_HELP)
    wait_parser.add_argument("mount", nargs="?", help="Mount name/path; default: all mounts.")
    wait_parser.add_argument(
        "--timeout", type=float, default=60.0, help="Maximum seconds to wait (default 60)."
    )
    wait_parser.add_argument("--json", action="store_true")
    wait_parser.set_defaults(action="wait")

    return parser


def main(sys_args: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(sys_args)

    socket_path = _normalize_socket(args)
    if not socket_path:
        parser.error(
            "the --socket argument or " f"{DEFAULT_SOCKET_ENV} environment variable is required"
        )

    try:
        if args.action == "list":
            status, payload = control_request(socket_path, "GET", "/mounts")
            if status != 200 or not payload.get("ok"):
                print(f"failed to query mount status: HTTP {status} {payload}", file=sys.stderr)
                return 3
            _print_listing(payload, args.json)
            return 0

        if args.action == "wait":
            # Poll the status endpoint until no mount has open draining
            # generations.  This keeps the CLI usable against any server.
            import time

            deadline = time.monotonic() + max(0.0, args.timeout)
            while True:
                status, payload = control_request(socket_path, "GET", "/mounts", timeout=10.0)
                if status != 200 or not payload.get("ok"):
                    print(f"failed to query mount status: HTTP {status} {payload}", file=sys.stderr)
                    return 3
                mounts = payload.get("mounts", [])
                if args.mount:
                    key = args.mount.strip("/")
                    mounts = [
                        m
                        for m in mounts
                        if str(m.get("name")) == key
                        or str(m.get("mount")) == args.mount
                        or str(m.get("mount")) == "/" + key
                    ]
                pending = [g for m in mounts for g in m.get("draining", []) if not g.get("closed")]
                if not pending:
                    if args.json:
                        print(json.dumps(payload, indent=2, sort_keys=True))
                    else:
                        print("all mounts drained; old generations have shut down.")
                    return 0
                if time.monotonic() >= deadline:
                    print(
                        f"timed out after {args.timeout:.0f}s waiting for draining generations: "
                        f"{json.dumps(pending, sort_keys=True)}",
                        file=sys.stderr,
                    )
                    if args.json:
                        print(json.dumps(payload, indent=2, sort_keys=True), file=sys.stderr)
                    return 5
                time.sleep(0.1)

        version = args.version_option or args.version_positional
        body: dict[str, Any] = {}
        if version:
            body["version"] = version
        if args.application:
            body["application"] = args.application
        if args.app_version:
            body["app_version"] = args.app_version
        if args.timeout is not None:
            body["timeout"] = args.timeout
        if args.wait:
            body["wait"] = True
        if args.drain_timeout is not None:
            body["drain_timeout"] = args.drain_timeout

        request_path = f"/mounts/{args.mount}/switch"
        if args.wait:
            client_timeout = 60.0 + (args.timeout or 0.0) + (args.drain_timeout or 0.0) + 30.0
        else:
            client_timeout = max(60.0, (args.timeout or 0.0) + 30.0)
        status, payload = control_request(
            socket_path,
            "POST",
            request_path,
            body=json.dumps(body).encode("utf-8"),
            timeout=client_timeout,
        )
        if status == 200 and payload.get("ok"):
            _print_switch_result(payload, args.json)
            return 0

        error = payload.get("error") or "switch_failed"
        message = payload.get("message") or payload
        print(
            f"mount switch failed ({error}); current version remains in service: {message}",
            file=sys.stderr,
        )
        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True), file=sys.stderr)
        if error in ("startup_failed", "unknown_version", "unknown_mount", "bad_request"):
            return 4
        if error == "startup_timeout":
            return 5
        return 3
    except (OSError, RuntimeError) as error:
        print(
            f"cannot communicate with mount control socket {socket_path}: {error}",
            file=sys.stderr,
        )
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
