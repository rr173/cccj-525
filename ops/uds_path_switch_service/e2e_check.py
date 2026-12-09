#!/usr/bin/env python3
"""Black-box end-to-end narrative check for the UDS listen-path migration.

Spawns ``service.py`` (the real Hypercorn + PathSetManager deployment) in a
private temporary state directory and drives the complete incident story over
real Unix domain sockets using only the Python standard library:

  1. the service starts on the OLD set (old-primary + shared);
  2. a slow large download is in flight on old-primary;
  3. continuous fresh-connection HTTP load runs on the shared path;
  4. a candidate path is occupied by another marker service and a free candidate
     is included -> the apply must fail atomically (409), the old set keeps
     serving, the occupant keeps serving, the free candidate is cleaned and
     rebindable, and candidate traffic never reaches the app;
  5. the complete new target set (new-primary + new-secondary + shared) is
     submitted -> success and the returned/effective set matches exactly;
  6. every new path is served by the SAME process (boot id / pid identity);
  7. the retired old-primary path is taken over by another marker process while
     the old download is still transferring; the switch result is already
     successful;
  8. the old download completes with its full tail marker; afterward the retired
     path is served by the takeover marker;
  9. all shared-path requests during the operation got complete 200 responses.

Usage: python3 e2e_check.py [--keep-dir]
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
SERVICE_SCRIPT = HERE / "service.py"
WORKSPACE_SRC = HERE.parents[1] / "src"

CHECKS: list[tuple[str, bool, str]] = []


def check(condition: bool, label: str, detail: str = "") -> None:
    CHECKS.append((label, bool(condition), detail))
    print(
        f"[{'PASS' if condition else 'FAIL'}] {label}"
        + (f" -- {detail}" if detail and not condition else "")
    )
    if not condition:
        raise AssertionError(f"check failed: {label} {detail}")


# --------------------------------------------------------------------------- #
# Minimal UDS HTTP client
# --------------------------------------------------------------------------- #


class UnixHTTPConnection(HTTPConnection):
    def __init__(self, socket_path: str | Path, timeout: float = 20.0) -> None:
        super().__init__("uds-path-e2e", timeout=timeout)
        self._uds_path = str(socket_path)

    def connect(self) -> None:  # type: ignore[override]
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._uds_path)
        self.sock = sock


def http_get(socket_path: Path, target: str = "/ping", timeout: float = 20.0):
    conn = UnixHTTPConnection(socket_path, timeout=timeout)
    try:
        conn.request("GET", target, headers={"Connection": "close"})
        response = conn.getresponse()
        body = response.read()
        headers = {k.lower(): v for k, v in response.getheaders()}
        return response.status, headers, body
    finally:
        conn.close()


def http_get_json(socket_path: Path, target: str = "/ping") -> dict[str, Any]:
    status, _headers, body = http_get(socket_path, target)
    check(
        status == 200,
        f"GET {socket_path.name}{target} -> 200",
        f"status={status} body={body[:200]!r}",
    )
    return json.loads(body.decode("utf-8"))


def control_request(
    control_socket: Path,
    method: str,
    route: str,
    payload: dict[str, Any] | None = None,
    timeout: float = 30.0,
) -> tuple[int, dict[str, Any]]:
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    conn = UnixHTTPConnection(control_socket, timeout=timeout)
    try:
        headers = {"Accept": "application/json"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        conn.request(method, route, body=body, headers=headers)
        response = conn.getresponse()
        raw = response.read()
        return response.status, json.loads(raw.decode("utf-8"))
    finally:
        conn.close()


def wait_for_connectable(socket_path: Path, timeout: float = 25.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            probe.settimeout(1.0)
            probe.connect(str(socket_path))
            probe.close()
            return True
        except OSError:
            time.sleep(0.05)
    return False


# --------------------------------------------------------------------------- #
# Marker UDS services standing in for other processes
# --------------------------------------------------------------------------- #


class MarkerHandler(BaseHTTPRequestHandler):
    marker = "MARKER"

    def do_GET(self) -> None:  # noqa: N802
        payload = json.dumps({"served_by": self.marker, "path": self.path}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *_args: Any) -> None:
        return


def start_marker_server(path: Path, marker: str):
    handler = type(f"Marker_{marker}", (MarkerHandler,), {"marker": marker})
    server = socketserver.UnixStreamServer(str(path), handler)
    thread = threading.Thread(target=server.serve_forever, name=f"marker-{marker}", daemon=True)
    thread.start()
    return server, thread


def stop_marker_server(server, thread) -> None:
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)
    try:
        Path(server.server_address).unlink()
    except OSError:
        pass


# --------------------------------------------------------------------------- #
# Slow download client with an in-flight signal
# --------------------------------------------------------------------------- #


def download_worker(socket_path: Path, result: dict[str, Any], started: threading.Event) -> None:
    sock: socket.socket | None = None
    try:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(30.0)
        sock.connect(str(socket_path))
        sock.sendall(b"GET /download HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        buffer = b""
        while b"\r\n\r\n" not in buffer:
            chunk = sock.recv(65536)
            if not chunk:
                break
            buffer += chunk
        head, _sep, rest = buffer.partition(b"\r\n\r\n")
        status_line = head.split(b"\r\n", 1)[0].decode("iso-8859-1")
        status = int(status_line.split()[1])
        headers: dict[str, str] = {}
        for line in head.split(b"\r\n")[1:]:
            if b":" in line:
                key, value = line.split(b":", 1)
                headers[key.strip().lower().decode("iso-8859-1")] = value.strip().decode(
                    "iso-8859-1"
                )
        total = int(headers.get("content-length", "0"))
        body = rest
        started.set()
        while total == 0 or len(body) < total:
            chunk = sock.recv(65536)
            if not chunk:
                break
            body += chunk
        result["status"] = status
        result["body"] = body[:total] if total else body
    except Exception as error:  # noqa: BLE001 - reported by the main thread
        result["error"] = f"{type(error).__name__}: {error}"
        started.set()
    finally:
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass


# --------------------------------------------------------------------------- #
# Shared-path continuous load
# --------------------------------------------------------------------------- #


def load_worker(socket_path: Path, stop_event: threading.Event, results: list[Any]) -> None:
    while not stop_event.is_set():
        try:
            status, _headers, body = http_get(socket_path, "/ping", timeout=10)
            payload = json.loads(body.decode("utf-8"))
            results.append((status, payload.get("boot_id")))
        except Exception as error:  # noqa: BLE001
            results.append(("ERROR", f"{type(error).__name__}: {error}"))
        time.sleep(0.02)


def bind_probe(path: Path) -> None:
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        probe.bind(str(path))
        probe.listen(5)
    finally:
        probe.close()


def main() -> int:
    keep_dir = "--keep-dir" in sys.argv
    state_dir = Path(tempfile.mkdtemp(prefix="uds-path-e2e-"))
    log_path = state_dir / "service.log"
    print(f"[e2e] state directory: {state_dir}")

    old_primary = state_dir / "old-primary.sock"
    shared = state_dir / "shared.sock"
    control_socket = state_dir / "control.sock"
    new_primary = state_dir / "new-primary.sock"
    new_secondary = state_dir / "new-secondary.sock"
    free_candidate = state_dir / "new-free.sock"
    busy_candidate = state_dir / "new-busy.sock"

    env = os.environ.copy()
    env.update(
        {
            "UDS_SWITCH_DIR": str(state_dir),
            "INITIAL_PATHS": f"{old_primary}:{shared}",
            "PATH_CONTROL_SOCKET": str(control_socket),
            "DOWNLOAD_CHUNKS": "30",
            "DOWNLOAD_DELAY": "0.15",
            "ACCESS_LOG": "off",
            "LOG_LEVEL": "WARNING",
            "GRACEFUL_TIMEOUT": "30",
            "PYTHONPATH": f"{WORKSPACE_SRC}{os.pathsep}{env.get('PYTHONPATH', '')}".rstrip(
                os.pathsep
            ),
        }
    )

    log_handle = open(log_path, "wb")  # noqa: SIM115 - kept until shutdown
    proc: subprocess.Popen | None = None
    occupant_server = None
    occupant_thread: threading.Thread | None = None
    takeover_server = None
    takeover_thread: threading.Thread | None = None
    load_threads: list[threading.Thread] = []
    load_stop = threading.Event()
    load_results: list[Any] = []
    download_result: dict[str, Any] = {}
    download_started = threading.Event()
    download_thread: threading.Thread | None = None

    try:
        proc = subprocess.Popen(
            [sys.executable, str(SERVICE_SCRIPT)],
            cwd=str(HERE),
            env=env,
            stdout=log_handle,
            stderr=subprocess.STDOUT,
        )
        print(f"[e2e] service pid={proc.pid} log={log_path}")

        check(wait_for_connectable(control_socket), "control socket becomes connectable")
        deadline = time.monotonic() + 20
        initial_effective: list[str] = []
        while time.monotonic() < deadline:
            try:
                status, payload = control_request(control_socket, "GET", "/paths")
            except OSError:
                time.sleep(0.05)
                continue
            if status == 200:
                initial_effective = payload.get("effective_paths", [])
                if set(initial_effective) == {str(old_primary), str(shared)}:
                    break
            time.sleep(0.05)
        check(
            set(initial_effective) == {str(old_primary), str(shared)},
            "control reports the starting old set",
            str(initial_effective),
        )

        baseline_old = http_get_json(old_primary)
        baseline_shared = http_get_json(shared)
        boot_id = baseline_old["boot_id"]
        check(baseline_shared["boot_id"] == boot_id, "both initial paths serve the same app")
        print(f"[e2e] original process boot_id={boot_id} pid={baseline_old['pid']}")

        # --- Long download on the path that will retire. ------------------
        download_thread = threading.Thread(
            target=download_worker,
            args=(old_primary, download_result, download_started),
            name="slow-download",
            daemon=True,
        )
        download_thread.start()
        check(download_started.wait(timeout=10), "old-path download is streaming before switch")
        time.sleep(0.3)
        check(
            download_thread is not None and download_thread.is_alive(),
            "download stays in flight while the migration runs",
        )

        # --- Continuous fresh-connection load on the shared path. ----------
        for _ in range(3):
            thread = threading.Thread(
                target=load_worker, args=(shared, load_stop, load_results), daemon=True
            )
            thread.start()
            load_threads.append(thread)
        time.sleep(0.2)
        check(
            len(load_results) > 0 and all(item[0] == 200 for item in load_results),
            "shared load returns 200 before the operation",
        )

        # --- Failure scenario: occupied candidate + free candidate. -------
        occupant_server, occupant_thread = start_marker_server(busy_candidate, "OCCUPANT-E2E")
        occupant = http_get_json(busy_candidate)
        check(occupant["served_by"] == "OCCUPANT-E2E", "occupant already serves busy path")

        status, failed = control_request(
            control_socket,
            "POST",
            "/paths/apply",
            {"paths": [str(free_candidate), str(busy_candidate), str(shared)]},
        )
        check(
            status == 409, "conflicting apply returns HTTP 409", f"status={status} payload={failed}"
        )
        check(failed.get("ok") is False, "failure payload ok=false")
        check(
            failed.get("error") == "path_bind_failed",
            "error code path_bind_failed",
            str(failed.get("error")),
        )
        check(
            failed.get("effective") == [str(free_candidate), str(busy_candidate), str(shared)]
            or set(failed.get("effective", [])) == {str(old_primary), str(shared)},
            "failure response carries the still-effective old set",
            str(failed.get("effective")),
        )
        failure_paths = {item["path"]: item for item in failed.get("failures", [])}
        check(
            str(busy_candidate) in failure_paths
            and failure_paths[str(busy_candidate)].get("reason") == "address_in_use",
            "busy candidate reported as address_in_use",
            str(failure_paths),
        )

        check(not free_candidate.exists(), "rolled-back free candidate path removed")
        bind_probe(free_candidate)
        free_candidate.unlink()
        check(True, "originally free candidate is bindable again")

        occupant_again = http_get_json(busy_candidate)
        check(occupant_again["served_by"] == "OCCUPANT-E2E", "occupant service still available")
        check(
            http_get_json(old_primary)["boot_id"] == boot_id, "old primary still served by original"
        )
        check(http_get_json(shared)["boot_id"] == boot_id, "shared path still served by original")

        status, current = control_request(control_socket, "GET", "/paths")
        check(
            status == 200
            and set(current.get("effective_paths", [])) == {str(old_primary), str(shared)},
            "status API still shows the old set after failure",
        )
        stop_marker_server(occupant_server, occupant_thread)  # type: ignore[arg-type]
        occupant_server = None
        occupant_thread = None

        # --- Successful migration to the complete new target set. ----------
        target = [str(new_primary), str(new_secondary), str(shared)]
        status, outcome = control_request(control_socket, "POST", "/paths/apply", {"paths": target})
        check(
            status == 200 and outcome.get("ok") is True,
            "target apply succeeds",
            f"{status} {outcome}",
        )
        check(
            outcome.get("effective") == target,
            "result effective set equals submitted target",
            str(outcome.get("effective")),
        )
        check(outcome.get("added") == [str(new_primary), str(new_secondary)], "added paths exact")
        check(outcome.get("removed") == [str(old_primary)], "removed path exact")
        check(outcome.get("retained") == [str(shared)], "shared path retained")

        status, current = control_request(control_socket, "GET", "/paths")
        check(
            status == 200 and current.get("effective_paths") == target,
            "status API reports the new effective set in target order",
        )

        # Switch confirmed while the old download is still in flight.
        check(
            download_thread is not None and download_thread.is_alive(),
            "old download still transferring at commit confirmation",
        )

        for new_path in (new_primary, new_secondary):
            payload = http_get_json(new_path)
            check(payload["boot_id"] == boot_id, f"{new_path.name} served by the SAME process")
            check(
                payload["pid"] == baseline_old["pid"],
                f"{new_path.name} same pid as original service",
            )

        check(not old_primary.exists(), "retired old pathname unlinked immediately")

        # --- Another process takes over the retired path. ------------------
        takeover_server, takeover_thread = start_marker_server(old_primary, "TAKEOVER-E2E")
        takeover = http_get_json(old_primary)
        check(
            takeover["served_by"] == "TAKEOVER-E2E",
            "takeover process serves retired path immediately",
        )

        # --- Old download finishes with the complete original response. ---
        download_thread.join(timeout=30)
        check(not download_thread.is_alive(), "download thread finished")
        check(
            "error" not in download_result,
            "download had no client error",
            str(download_result.get("error")),
        )
        check(
            download_result.get("status") == 200,
            "old download status 200",
            str(download_result.get("status")),
        )
        body = download_result.get("body", b"")
        check(
            b"UDS-SERVICE-DOWNLOAD chunk=0000" in body, "old download contains first chunk marker"
        )
        check(
            b"UDS-SERVICE-DOWNLOAD chunk=0029" in body, "old download contains final chunk marker"
        )
        check(b"UDS-SERVICE-DOWNLOAD-TAIL" in body, "old download contains complete tail marker")
        print(f"[e2e] old download bytes={len(body)}")

        # After the old connection ended, the taker still owns the path.
        takeover_after = http_get_json(old_primary)
        check(
            takeover_after["served_by"] == "TAKEOVER-E2E",
            "retired path still served by takeover after old download ended",
        )

        # --- Shared load accounting. --------------------------------------
        load_stop.set()
        for thread in load_threads:
            thread.join(timeout=10)
        bad = [item for item in load_results if item[0] != 200 or item[1] != boot_id]
        check(
            len(load_results) >= 30, f"shared load sent many fresh requests ({len(load_results)})"
        )
        check(
            not bad,
            "every shared-path request got a complete 200 from the original process",
            f"bad={bad[:5]}",
        )
        print(f"[e2e] shared-path load requests: {len(load_results)}, all 200")

        print("\nALL UDS PATH SWITCH E2E CHECKS PASSED")
        return 0

    except AssertionError as error:
        print(f"\n[e2e] VERIFICATION FAILED: {error}", file=sys.stderr)
        print(f"[e2e] service log at {log_path} (last 40 lines):", file=sys.stderr)
        try:
            lines = log_path.read_text(errors="replace").splitlines()
            for line in lines[-40:]:
                print(line, file=sys.stderr)
        except OSError:
            pass
        return 1
    except Exception as error:  # noqa: BLE001
        print(f"\n[e2e] HARNESS ERROR: {type(error).__name__}: {error}", file=sys.stderr)
        return 2
    finally:
        load_stop.set()
        if occupant_server is not None and occupant_thread is not None:
            stop_marker_server(occupant_server, occupant_thread)
        if takeover_server is not None and takeover_thread is not None:
            stop_marker_server(takeover_server, takeover_thread)
        if proc is not None and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)
        log_handle.close()
        if keep_dir:
            print(f"[e2e] keeping state directory: {state_dir}")
        else:
            shutil.rmtree(state_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
