from __future__ import annotations

import argparse
import http.client
import json
import os
import socket
import sys
from pathlib import Path
from typing import Any

DEFAULT_SOCKET_ENV = "HYPERCORN_CA_CONTROL_SOCKET"


class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str, timeout: float = 15.0) -> None:
        super().__init__("hypercorn-ca-control", timeout=timeout)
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
) -> tuple[int, dict[str, Any]]:
    connection = UnixHTTPConnection(socket_path)
    try:
        headers = {"Accept": "application/json"}
        if body is not None:
            headers["Content-Type"] = "application/x-pem-file"
        connection.request(method, path, body=body, headers=headers)
        response = connection.getresponse()
        raw = response.read()
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise RuntimeError(f"Control socket returned invalid JSON: {raw!r}") from error
        return response.status, payload
    finally:
        connection.close()


def _print_fingerprints(payload: dict[str, Any], as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, indent=2, sort_keys=True))
        return

    print(f"revision: {payload.get('revision')}")
    print(f"certificate_count: {payload.get('certificate_count')}")
    for certificate in payload.get("certificates", []):
        print(certificate["fingerprint_sha256"])
        print(f"  subject: {certificate.get('subject')}")
        print(f"  issuer:  {certificate.get('issuer')}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="hypercorn-ca",
        description="Query and rotate the active client CA trust of a Hypercorn process.",
    )
    parser.add_argument(
        "--socket",
        default=os.environ.get(DEFAULT_SOCKET_ENV),
        help=f"Path to the Hypercorn CA control Unix socket (or ${DEFAULT_SOCKET_ENV}).",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    fingerprints = subparsers.add_parser(
        "fingerprints",
        aliases=["show", "status"],
        help="Show SHA-256 fingerprints of the currently effective client CA certificates.",
    )
    fingerprints.add_argument(
        "--socket",
        default=argparse.SUPPRESS,
        help=f"Path to the CA control Unix socket (or ${DEFAULT_SOCKET_ENV}).",
    )
    fingerprints.add_argument(
        "--json", action="store_true", help="Print machine-readable JSON output."
    )
    fingerprints.set_defaults(action="fingerprints")

    replace = subparsers.add_parser(
        "replace",
        aliases=["rotate"],
        help="Validate and install a new PEM client trust bundle in the running process.",
    )
    replace.add_argument(
        "--socket",
        default=argparse.SUPPRESS,
        help=f"Path to the CA control Unix socket (or ${DEFAULT_SOCKET_ENV}).",
    )
    replace.add_argument("--file", "-f", required=True, help="Path to the new PEM trust file.")
    replace.add_argument("--json", action="store_true", help="Print machine-readable JSON output.")
    replace.set_defaults(action="replace")
    return parser


def main(sys_args: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(sys_args)

    if not args.socket:
        parser.error(
            "the --socket argument or HYPERCORN_CA_CONTROL_SOCKET environment variable is required"
        )

    try:
        if args.action == "fingerprints":
            status, payload = control_request(args.socket, "GET", "/ca/fingerprints")
            if status != 200 or not payload.get("ok"):
                print(f"failed to query CA trust: HTTP {status} {payload}", file=sys.stderr)
                return 3
            _print_fingerprints(payload, args.json)
            return 0

        pem_path = Path(args.file)
        try:
            pem = pem_path.read_bytes()
        except OSError as error:
            print(f"cannot read PEM trust file {pem_path}: {error}", file=sys.stderr)
            return 2

        status, payload = control_request(args.socket, "POST", "/ca/trust", body=pem)
        if status == 422 or not payload.get("ok"):
            message = payload.get("message") or payload.get("error") or payload
            print(
                f"CA trust replacement rejected; current trust remains active: {message}",
                file=sys.stderr,
            )
            if args.json:
                print(json.dumps(payload, indent=2, sort_keys=True), file=sys.stderr)
            return 4 if status == 422 else 3

        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True))
        else:
            print(
                f"CA trust updated to revision {payload.get('revision')} "
                f"with {payload.get('certificate_count')} certificate(s)."
            )
            _print_fingerprints(payload, False)
        return 0
    except (OSError, RuntimeError) as error:
        print(f"cannot communicate with CA control socket {args.socket}: {error}", file=sys.stderr)
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
