"""Acceptance tests for runtime UDS listen-path-set migration.

This is the Unix-domain-socket counterpart of ``test_mount_switch.py`` and
exercises the exact operator scenario: a single asyncio Hypercorn worker serves
HTTP over several UDS paths (an old primary and a shared path).  The on-call
engineer submits the *complete* target path set over the local control socket in
one operation and receives the result plus the actually effective set.

Covered semantics (matching the incident specification):

* successful apply makes every target path reach the *same* original process;
  paths leaving the set are closed and unlinked immediately and can be bound by
  another process at once;
* at least one currently active (shared) path must be retained; empty / full
  replacement targets are rejected with no state change;
* if any new path is occupied by another service or cannot listen, the whole
  operation fails explicitly: the previous set keeps serving, the occupant
  keeps serving, candidate paths created by the attempt are removed and return
  to bindable state, and candidate requests never reach the application;
* the CLI (``hypercorn.path_cli`` / ``hypercorn-path``) drives the same API with
  the documented exit codes;
* fresh connections on the shared path throughout the operation all receive
  complete responses;
* a large download entered through a removed path is not cut off: the switch
  confirms success while the download is still transferring, the old response
  finishes with its tail marker, and afterward the retired path is served by a
  process that took it over.
"""

from __future__ import annotations

import asyncio
import io
import json
import os
import socket
import socketserver
import threading
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from typing import Any

import pytest

from hypercorn.app_wrappers import ASGIWrapper
from hypercorn.asyncio.run import worker_serve
from hypercorn.config import Config
from hypercorn.path_cli import control_request, main as path_cli_main

# --------------------------------------------------------------------------- #
# Instrumented application
# --------------------------------------------------------------------------- #


class UDSDemoApp:
    """Minimal HTTP app with counters and a gated large download."""

    def __init__(self) -> None:
        import uuid

        self.boot_id = uuid.uuid4().hex[:16]
        self.pid = os.getpid()
        self.shutdown_count = 0
        self.request_count = 0
        self.url_paths: list[str] = []
        self.download_starts = 0
        self.download_finished: list[float] = []

        import asyncio

        self.stream_started = asyncio.Event()
        self.release_stream = asyncio.Event()

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            await self._lifespan(receive, send)
            return
        await self._http(scope, receive, send)

    async def _lifespan(self, receive: Any, send: Any) -> None:
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif message["type"] == "lifespan.shutdown":
                self.shutdown_count += 1
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _drain_request(self, receive: Any) -> None:
        while True:
            message = await receive()
            if message.get("type") == "http.disconnect":
                return
            if message.get("type") == "http.request" and not message.get("more_body", False):
                return

    async def _send_json(self, send: Any, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode("ascii")),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})

    async def _http(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        await self._drain_request(receive)
        self.request_count += 1
        seq = self.request_count
        path = scope.get("path", "/")
        self.url_paths.append(path)

        if path == "/ping":
            await self._send_json(
                send,
                200,
                {
                    "ok": True,
                    "service": "uds-path-switch-demo",
                    "boot_id": self.boot_id,
                    "pid": self.pid,
                    "seq": seq,
                    "path": path,
                },
            )
            return

        if path == "/download":
            await self._download(send)
            return

        await self._send_json(send, 404, {"ok": False, "error": "not_found", "path": path})

    async def _download(self, send: Any) -> None:
        import asyncio
        import time

        self.download_starts += 1
        chunks: list[bytes] = []
        for index in range(6):
            chunks.append(b"UDS-OLD-DOWNLOAD-CHUNK-%04d-" % index + b"x" * (16 * 1024))
        tail = f"UDS-OLD-DOWNLOAD-TAIL boot={self.boot_id} pid={self.pid}\n".encode()
        chunks.append(tail)
        total = sum(len(chunk) for chunk in chunks)

        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"content-type", b"application/octet-stream"),
                    (b"content-length", str(total).encode("ascii")),
                ],
            }
        )

        # First chunk is out before the gate; the switch happens while the
        # response is paused here.
        await send({"type": "http.response.body", "body": chunks[0], "more_body": True})
        self.stream_started.set()
        for chunk_body in chunks[1:3]:
            await send({"type": "http.response.body", "body": chunk_body, "more_body": True})
            await asyncio.sleep(0.05)

        await self.release_stream.wait()

        for chunk_body in chunks[3:]:
            await send({"type": "http.response.body", "body": chunk_body, "more_body": True})
        await send({"type": "http.response.body", "body": b"", "more_body": False})
        self.download_finished.append(time.monotonic())


# --------------------------------------------------------------------------- #
# UDS HTTP client (stdlib asyncio; every call opens a fresh connection)
# --------------------------------------------------------------------------- #


async def uds_request(
    socket_path: str | Path,
    target: str = "/ping",
    *,
    method: str = "GET",
    timeout: float = 15.0,
) -> tuple[int, dict[str, str], bytes]:
    reader, writer = await asyncio_open_unix(str(socket_path), timeout)
    try:
        request = (
            f"{method} {target} HTTP/1.1\r\n" "Host: localhost\r\n" "Connection: close\r\n\r\n"
        ).encode("ascii")
        writer.write(request)
        await writer.drain()

        header_block = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=timeout)
        header_text = header_block.decode("iso-8859-1")
        lines = header_text.split("\r\n")
        status = int(lines[0].split()[1])
        headers: dict[str, str] = {}
        for line in lines[1:]:
            if ":" in line:
                name, value = line.split(":", 1)
                headers[name.strip().lower()] = value.strip()

        length = headers.get("content-length")
        if length is not None:
            body = await asyncio.wait_for(reader.readexactly(int(length)), timeout=timeout)
        else:
            body = await asyncio.wait_for(reader.read(), timeout=timeout)
        return status, headers, body
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except OSError:
            # TimeoutError is an OSError subclass on Python 3.11; peer resets
            # and closed transports are harmless during cleanup.
            pass


async def asyncio_open_unix(path: str, timeout: float):
    import asyncio

    return await asyncio.wait_for(asyncio.open_unix_connection(path), timeout=timeout)


async def uds_get_json(socket_path: str | Path, target: str = "/ping") -> dict[str, Any]:
    status, _headers, body = await uds_request(socket_path, target)
    assert status == 200, f"expected 200 from {socket_path}{target}, got {status}: {body!r}"
    return json.loads(body.decode("utf-8"))


# --------------------------------------------------------------------------- #
# Threaded marker UDS servers (stand-ins for other processes)
# --------------------------------------------------------------------------- #


class _MarkerHandler(BaseHTTPRequestHandler):
    marker = "MARKER"

    def do_GET(self) -> None:  # noqa: N802 - stdlib naming
        payload = json.dumps({"served_by": self.marker, "path": self.path}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *_args: Any) -> None:
        return


def start_marker_server(
    path: Path | str, marker: str
) -> tuple[socketserver.UnixStreamServer, threading.Thread]:
    handler = type("MarkerHandler", (_MarkerHandler,), {"marker": marker})
    server = socketserver.UnixStreamServer(str(path), handler)
    thread = threading.Thread(target=server.serve_forever, name=f"marker-{marker}", daemon=True)
    thread.start()
    return server, thread


def stop_marker_server(server: socketserver.UnixStreamServer, thread: threading.Thread) -> None:
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)
    try:
        Path(server.server_address).unlink()
    except OSError:
        pass


# --------------------------------------------------------------------------- #
# Service harness
# --------------------------------------------------------------------------- #


async def wait_for_control_ready(
    control_socket: Path,
    server_task: Any,
    expected_paths: list[Path],
) -> None:
    import asyncio

    for _ in range(500):
        if server_task.done():
            exception = server_task.exception()
            if exception is not None:
                raise exception
        try:
            reader, writer = await asyncio.open_unix_connection(str(control_socket))
        except OSError:
            await asyncio.sleep(0.02)
            continue
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:
            pass
        break

    expected = {str(p) for p in expected_paths}
    for _ in range(250):
        try:
            status, payload = await asyncio.to_thread(
                control_request, str(control_socket), "GET", "/paths"
            )
        except OSError:
            await asyncio.sleep(0.02)
            continue
        if status == 200 and set(payload.get("effective_paths", [])) == expected:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(
        f"path control did not reach expected initial set {expected}; "
        f"last status={status if 'status' in locals() else None}"
    )


async def start_uds_service(
    tmp_path: Path,
    initial_paths: list[Path],
    app: UDSDemoApp | None = None,
    *,
    control_name: str = "path-control.sock",
) -> dict[str, Any]:
    import asyncio

    app = app or UDSDemoApp()
    config = Config()
    config.bind = [f"unix:{path}" for path in initial_paths]
    config.errorlog = "-"
    config.accesslog = None
    config.keep_alive_timeout = 5
    config.graceful_timeout = 10
    config.read_timeout = 30
    control_socket = tmp_path / control_name
    config.path_control_socket = str(control_socket)
    config.path_control_socket_mode = 0o600

    sockets = config.create_sockets()
    shutdown = asyncio.Event()
    server_task = asyncio.create_task(
        worker_serve(
            ASGIWrapper(app),
            config,
            sockets=sockets,
            shutdown_trigger=shutdown.wait,
        )
    )
    await wait_for_control_ready(control_socket, server_task, initial_paths)
    return {
        "app": app,
        "config": config,
        "control": control_socket,
        "shutdown": shutdown,
        "task": server_task,
    }


async def stop_uds_service(harness: dict[str, Any]) -> None:
    import asyncio

    harness["shutdown"].set()
    await asyncio.wait_for(
        asyncio.gather(harness["task"], return_exceptions=True),
        timeout=25,
    )


def control_json(
    socket_path: Path,
    method: str,
    route: str,
    payload: Any = None,
) -> tuple[int, dict[str, Any]]:
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    return control_request(str(socket_path), method, route, body=body)


async def shared_load(path: Path, stop_event: Any, results: list[Any]) -> None:
    import asyncio

    while not stop_event.is_set():
        try:
            status, _headers, body = await uds_request(path, "/ping", timeout=10)
            payload = json.loads(body.decode("utf-8"))
            results.append((status, payload.get("boot_id")))
        except Exception as error:  # noqa: BLE001 - record any breakage
            results.append(("ERROR", f"{type(error).__name__}: {error}"))
        await asyncio.sleep(0.01)


async def hammer_path(path: Path, duration: float = 1.0) -> int:
    import asyncio

    loop = asyncio.get_running_loop()
    deadline = loop.time() + duration
    attempts = 0
    while loop.time() < deadline:
        try:
            await uds_request(path, "/ping", timeout=2)
        except Exception:  # noqa: BLE001 - candidate may be refused/reset
            pass
        attempts += 1
        await asyncio.sleep(0.005)
    return attempts


# --------------------------------------------------------------------------- #
# Tests
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_failed_apply_is_atomic_conflict_cleanup_and_app_isolation(
    tmp_path: Path,
) -> None:
    import asyncio

    old_a = tmp_path / "old-primary.sock"
    shared = tmp_path / "shared.sock"
    free_candidate = tmp_path / "new-free.sock"
    busy_candidate = tmp_path / "new-busy.sock"

    harness = await start_uds_service(tmp_path, [old_a, shared])
    app: UDSDemoApp = harness["app"]
    ctl: Path = harness["control"]
    marker_server = marker_thread = None
    try:
        # Baseline traffic on the original set enters the application.
        baseline = await uds_get_json(old_a)
        assert baseline["boot_id"] == app.boot_id
        baseline_shared = await uds_get_json(shared)
        assert baseline_shared["boot_id"] == app.boot_id
        requests_before_failure = app.request_count
        assert requests_before_failure == 2

        # Another process already owns the busy candidate path.
        marker_server, marker_thread = start_marker_server(busy_candidate, "OCCUPANT-OK")
        occupant = await uds_get_json(busy_candidate)
        assert occupant["served_by"] == "OCCUPANT-OK"

        # Hammer the free candidate while the failed operation is in flight.
        hammer_task = asyncio.create_task(hammer_path(free_candidate, duration=1.2))
        await asyncio.sleep(0.05)

        # One atomic submission: free candidate + occupied candidate + shared.
        status, failed = await asyncio.to_thread(
            control_json,
            ctl,
            "POST",
            "/paths/apply",
            {"paths": [str(free_candidate), str(busy_candidate), str(shared)]},
        )
        hammer_attempts = await hammer_task

        assert status == 409
        assert failed["ok"] is False
        assert failed["error"] == "path_bind_failed"
        assert failed["effective"] == [str(old_a), str(shared)]
        assert failed["requested"] == [
            str(free_candidate),
            str(busy_candidate),
            str(shared),
        ]
        failure_paths = {item["path"]: item for item in failed["failures"]}
        assert str(busy_candidate) in failure_paths
        assert failure_paths[str(busy_candidate)]["reason"] == "address_in_use"

        # Let any queued candidate connections settle; the app must not have
        # processed a single candidate request.
        await asyncio.sleep(0.3)
        assert hammer_attempts > 0
        assert (
            app.request_count == requests_before_failure
        ), f"candidate traffic entered the app: {app.url_paths}"

        # The originally free candidate was rolled back: path gone and bindable.
        assert not free_candidate.exists()
        probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            probe.bind(str(free_candidate))
            probe.listen(5)
        finally:
            probe.close()
            free_candidate.unlink(missing_ok=True)

        # The occupying service is still available on its path.
        occupant_again = await uds_get_json(busy_candidate)
        assert occupant_again["served_by"] == "OCCUPANT-OK"

        # The original set keeps serving the original Hypercorn process.
        assert (await uds_get_json(old_a))["boot_id"] == app.boot_id
        assert (await uds_get_json(shared))["boot_id"] == app.boot_id

        status, current = await asyncio.to_thread(control_json, ctl, "GET", "/paths")
        assert status == 200
        assert current["effective_paths"] == [str(old_a), str(shared)]

        # The bundled CLI reports the rejection with exit code 4.
        rc = await asyncio.to_thread(
            path_cli_main,
            ["--socket", str(ctl), "apply", str(busy_candidate), str(shared), "--json"],
        )
        assert rc == 4

        # The CLI status command works and shows the unchanged effective set.
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc_status = await asyncio.to_thread(
                path_cli_main, ["--socket", str(ctl), "status", "--json"]
            )
        assert rc_status == 0
        listed = json.loads(buf.getvalue())
        assert set(listed["effective_paths"]) == {str(old_a), str(shared)}
    finally:
        if marker_server is not None:
            stop_marker_server(marker_server, marker_thread)
        await stop_uds_service(harness)


@pytest.mark.asyncio
async def test_successful_switch_download_drain_and_path_takeover(tmp_path: Path) -> None:
    import asyncio

    old_dl = tmp_path / "old-download.sock"
    shared = tmp_path / "shared.sock"
    new_a = tmp_path / "new-a.sock"
    new_b = tmp_path / "new-b.sock"
    taken_over = old_dl  # the retired path is taken over by another process

    harness = await start_uds_service(tmp_path, [old_dl, shared])
    app: UDSDemoApp = harness["app"]
    ctl: Path = harness["control"]
    load_stop = asyncio.Event()
    load_results: list[Any] = []
    load_task = asyncio.create_task(shared_load(shared, load_stop, load_results))
    takeover_server = takeover_thread = None
    try:
        # A large download enters through the path that will leave the set.
        download_task = asyncio.create_task(uds_request(old_dl, "/download", timeout=30))
        await asyncio.wait_for(app.stream_started.wait(), timeout=5.0)
        await asyncio.sleep(0.2)
        assert not download_task.done()
        assert app.download_starts == 1

        # Continuous fresh-connection traffic on the shared path runs through
        # the whole operation.
        await asyncio.sleep(0.3)
        assert load_results and all(item[0] == 200 for item in load_results[:5])

        # One complete target submission: two new paths + the shared path;
        # old_dl is retired while its download is still transferring.
        status, outcome = await asyncio.to_thread(
            control_json,
            ctl,
            "POST",
            "/paths/apply",
            {"paths": [str(new_a), str(new_b), str(shared)]},
        )
        assert status == 200, outcome
        assert outcome["ok"] is True
        assert outcome["effective"] == [str(new_a), str(new_b), str(shared)]
        assert outcome["added"] == [str(new_a), str(new_b)]
        assert outcome["removed"] == [str(old_dl)]
        assert outcome["retained"] == [str(shared)]
        assert outcome["changed"] is True

        # The switch is confirmed before the old download finishes.
        assert not download_task.done()
        assert app.release_stream is not None and not app.release_stream.is_set()

        status, current = await asyncio.to_thread(control_json, ctl, "GET", "/paths")
        assert status == 200
        assert set(current["effective_paths"]) == {str(new_a), str(new_b), str(shared)}

        # Every target path is served by the same original Hypercorn process.
        for new_path in (new_a, new_b):
            payload = await uds_get_json(new_path)
            assert payload["ok"] is True
            assert payload["boot_id"] == app.boot_id
            assert payload["pid"] == os.getpid() or payload["pid"] == app.pid

        # The retired pathname is gone and immediately bindable by another
        # process, which takes it over.
        assert not old_dl.exists()
        takeover_server, takeover_thread = start_marker_server(taken_over, "TAKEOVER-OK")
        takeover = await uds_get_json(old_dl)
        assert takeover["served_by"] == "TAKEOVER-OK"

        # Let the old download finish normally; it must contain the complete
        # original response including the tail marker.
        app.release_stream.set()
        dl_status, _headers, dl_body = await asyncio.wait_for(download_task, timeout=20.0)
        assert dl_status == 200
        assert b"UDS-OLD-DOWNLOAD-CHUNK-0000" in dl_body
        assert b"UDS-OLD-DOWNLOAD-CHUNK-0005" in dl_body
        assert b"UDS-OLD-DOWNLOAD-TAIL" in dl_body
        assert len(app.download_finished) == 1

        # After the old connection ended, the retired path is still served by
        # the process that took it over.
        takeover_after = await uds_get_json(old_dl)
        assert takeover_after["served_by"] == "TAKEOVER-OK"

        # Shared-path load stayed healthy for the entire migration.
        load_stop.set()
        await asyncio.wait_for(load_task, timeout=10.0)
        assert len(load_results) > 10, load_results[:5]
        assert all(item[0] == 200 and item[1] == app.boot_id for item in load_results), [
            item for item in load_results if item[0] != 200
        ][:5]

        # New paths keep serving after the narrative.
        assert (await uds_get_json(new_a))["boot_id"] == app.boot_id
        assert (await uds_get_json(shared))["boot_id"] == app.boot_id
    finally:
        load_stop.set()
        if not load_task.done():
            load_task.cancel()
        if takeover_server is not None:
            stop_marker_server(takeover_server, takeover_thread)
        await stop_uds_service(harness)

    assert app.shutdown_count == 1


@pytest.mark.asyncio
async def test_apply_validation_rejects_empty_and_full_replacement(tmp_path: Path) -> None:
    new_only = tmp_path / "brand-new.sock"
    shared = tmp_path / "shared.sock"
    old_a = tmp_path / "old-a.sock"

    harness = await start_uds_service(tmp_path, [old_a, shared])
    ctl: Path = harness["control"]
    try:
        # Empty target set is a bad request and changes nothing.
        status, payload = await asyncio.to_thread(
            control_json, ctl, "POST", "/paths/apply", {"paths": []}
        )
        assert status == 400
        assert payload["ok"] is False
        assert payload["error"] in ("invalid_path_set", "empty_path_set")
        assert (await uds_get_json(old_a))["ok"] is True
        assert (await uds_get_json(shared))["ok"] is True

        # Replacing every current path violates the retain-at-least-one rule.
        status, payload = await asyncio.to_thread(
            control_json, ctl, "POST", "/paths/apply", {"paths": [str(new_only)]}
        )
        assert status == 422
        assert payload["error"] == "no_current_path_retained"
        assert payload["effective"] == [str(old_a), str(shared)]
        assert not new_only.exists()

        # Malformed payload type is rejected explicitly.
        status, payload = await asyncio.to_thread(
            control_json, ctl, "POST", "/paths/apply", {"paths": 12345}
        )
        assert status == 400
        assert payload["ok"] is False

        # No state changed: the original set still serves.
        status, current = await asyncio.to_thread(control_json, ctl, "GET", "/paths")
        assert current["effective_paths"] == [str(old_a), str(shared)]
        assert (await uds_get_json(old_a))["ok"] is True
        assert (await uds_get_json(shared))["ok"] is True

        # A no-op re-submission of the exact current set succeeds.
        status, outcome = await asyncio.to_thread(
            control_json, ctl, "POST", "/paths/apply", {"paths": [str(old_a), str(shared)]}
        )
        assert status == 200 and outcome["ok"] is True
        assert outcome["changed"] is False
        assert outcome["added"] == [] and outcome["removed"] == []
    finally:
        await stop_uds_service(harness)


@pytest.mark.asyncio
async def test_cli_health_status_and_apply(tmp_path: Path) -> None:
    old_a = tmp_path / "old-a.sock"
    shared = tmp_path / "shared.sock"
    new_a = tmp_path / "new-a.sock"
    ctl = tmp_path / "path-control.sock"

    harness = await start_uds_service(tmp_path, [old_a, shared], control_name="path-control.sock")
    try:
        rc = await asyncio.to_thread(path_cli_main, ["--socket", str(ctl), "health"])
        assert rc == 0

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = await asyncio.to_thread(path_cli_main, ["--socket", str(ctl), "status", "--json"])
        assert rc == 0
        listed = json.loads(buf.getvalue())
        assert set(listed["effective_paths"]) == {str(old_a), str(shared)}

        # CLI apply with the complete new set (shared retained).
        rc = await asyncio.to_thread(
            path_cli_main,
            ["--socket", str(ctl), "apply", str(new_a), str(shared), "--json"],
        )
        assert rc == 0
        assert (await uds_get_json(new_a))["ok"] is True
        assert not old_a.exists()

        # CLI apply missing all paths exits with argparse usage code 2.
        with pytest.raises(SystemExit) as exc_info:
            await asyncio.to_thread(path_cli_main, ["--socket", str(ctl), "apply"])
        assert exc_info.value.code == 2
    finally:
        await stop_uds_service(harness)


def test_normalize_uds_path_and_target() -> None:
    from hypercorn.path_manager import InvalidPathSetError, normalize_uds_path, PathSetManager

    assert normalize_uds_path("unix:/tmp/dir/a.sock") == "/tmp/dir/a.sock"
    assert normalize_uds_path("unix:///tmp/dir/a.sock") == "/tmp/dir/a.sock"
    assert normalize_uds_path("/tmp/dir//a.sock") == "/tmp/dir/a.sock"
    assert normalize_uds_path("relative.sock") == str(Path.cwd() / "relative.sock")

    target = PathSetManager.normalize_target(
        [
            "unix:/tmp/a.sock",
            "/tmp/b.sock,/tmp/c.sock",
            {"path": "/tmp/d.sock"},
            ["/tmp/e.sock"],
            "/tmp/a.sock",  # deduped
        ]
    )
    assert target == [
        "/tmp/a.sock",
        "/tmp/b.sock",
        "/tmp/c.sock",
        "/tmp/d.sock",
        "/tmp/e.sock",
    ]

    with pytest.raises(InvalidPathSetError):
        normalize_uds_path("/tmp/" + "x" * 120 + ".sock")

    assert PathSetManager.normalize_target(None) == []
    with pytest.raises(InvalidPathSetError):
        PathSetManager.normalize_target(123)
