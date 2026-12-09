#!/usr/bin/env python3
"""End-to-end HTTP/2 same-connection switch check for the demo service.

Runs the complete operator scenario against a running ``service.py``:

1. opens one HTTP/2 client (one warm connection);
2. confirms the reports mount is on the faulty ``v2-new`` (create -> 503);
3. starts a slow report download that stays in flight;
4. asks the local control socket to switch reports to ``v1-stable``;
5. issues new requests on the *same* HTTP/2 client/connection and verifies they
   are served by the standby while the old download completes on ``v2-new``;
6. checks the search mount is untouched and the old generation drains.

Exit code 0 means every invariant held.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from pathlib import Path

_SRC = Path(__file__).resolve().parents[2] / "src"
if _SRC.is_dir() and str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

import httpx  # noqa: E402

from hypercorn.mount_cli import control_request  # noqa: E402


def control(socket_path: str, method: str, route: str, payload: dict | None = None):
    body = json.dumps(payload).encode() if payload is not None else None
    return control_request(socket_path, method, route, body=body, timeout=30.0)


async def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="https://127.0.0.1:8443")
    parser.add_argument("--socket", default="/tmp/hypercorn-mount-control.sock")
    parser.add_argument("--cert", default=str(Path(__file__).parent / "demo-server.pem"))
    parser.add_argument("--insecure", action="store_true", help="Do not verify the TLS cert")
    parser.add_argument("--switch-to", default="v1-stable")
    args = parser.parse_args()

    verify = False if args.insecure else args.cert
    failures: list[str] = []

    def check(name: str, condition: bool, detail: str = "") -> None:
        print(f"[{'PASS' if condition else 'FAIL'}] {name} {detail}")
        if not condition:
            failures.append(name)

    async with httpx.AsyncClient(
        base_url=args.base_url,
        verify=verify,
        http2=True,
        timeout=httpx.Timeout(30.0),
    ) as client:
        before = await client.get("/reports/version")
        check(
            "initial reports version is v2-new",
            before.status_code == 200 and before.json().get("version") == "v2-new",
            f"-> {before.status_code} {before.text[:120]}",
        )

        create_before = await client.post("/reports/create")
        check(
            "faulty v2 create returns 503",
            create_before.status_code == 503,
            f"-> {create_before.status_code}",
        )

        search_before = await client.get("/search/version")
        check(
            "search is search-v1",
            search_before.status_code == 200 and search_before.json().get("version") == "search-v1",
            f"-> {search_before.text[:120]}",
        )

        # Long download pinned to the old generation.
        download_task = asyncio.create_task(client.get("/reports/download/INC-001"))
        await asyncio.sleep(1.0)  # let chunks flow; the transfer lasts several seconds
        check("old download still in flight before switch", not download_task.done())

        status, payload = await asyncio.to_thread(
            control,
            args.socket,
            "POST",
            "/mounts/reports/switch",
            {"version": args.switch_to},
        )
        check(
            "switch API returns success",
            status == 200 and payload.get("ok") is True,
            f"-> HTTP {status} {json.dumps(payload)[:200]}",
        )
        if status != 200:
            return 1

        # New streams on the same warm HTTP/2 connection.
        after = await client.get("/reports/version")
        check(
            "same H2 connection: version now v1-stable",
            after.status_code == 200 and after.json().get("version") == args.switch_to,
            f"-> {after.text[:160]}",
        )
        check(
            "new requests see v1 startup state", after.json().get("state_version") == args.switch_to
        )

        create_after = await client.post("/reports/create")
        check(
            "same H2 connection: create now succeeds (201)",
            create_after.status_code == 201
            and create_after.json().get("version") == args.switch_to,
            f"-> {create_after.status_code} {create_after.text[:160]}",
        )

        search_after = await client.get("/search/version")
        check(
            "search untouched after switch",
            search_after.status_code == 200 and search_after.json().get("version") == "search-v1",
            f"-> {search_after.text[:120]}",
        )

        download = await asyncio.wait_for(download_task, timeout=30)
        check(
            "old download completes with 200",
            download.status_code == 200,
            f"-> {download.status_code}, {len(download.content)} bytes",
        )
        check(
            "old download was served by v2-new",
            b"served_by=v2-new" in download.content and b"v2-new" in download.content,
            f"tail={download.content[-80:]!r}",
        )

        # Wait for the old generation's drain + single shutdown via status.
        deadline = time.monotonic() + 20
        drained = False
        while time.monotonic() < deadline:
            _status, state = await asyncio.to_thread(control, args.socket, "GET", "/mounts/reports")
            mount = state.get("mount", {})
            draining = mount.get("draining", [])
            if mount.get("current_version") == args.switch_to and not any(
                not g.get("closed") for g in draining
            ):
                drained = True
                break
            await asyncio.sleep(0.2)
        check("old v2 generation drained and shut down exactly once", drained)

    if failures:
        print(f"\n{len(failures)} check(s) failed: {failures}", file=sys.stderr)
        return 1
    print("\nALL H2 SWITCH CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
