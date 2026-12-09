#!/usr/bin/env python3
"""Run the reports + search Hypercorn service with hot mount switching.

The process serves a :class:`hypercorn.mount_manager.MountManager` as its root
ASGI application on the configured bind.  A local Unix control socket exposes
version inspection and switch operations used by ``ctl.sh`` /
``hypercorn-mount``.  Switching a mount never restarts the process and never
changes the listen address.

Environment variables:
    BIND                  listen address (default 127.0.0.1:8080)
    MOUNT_CONTROL_SOCKET  control Unix socket path
                          (default /tmp/hypercorn-mount-control.sock)
    TLS_CERT / TLS_KEY    optional PEM certificate/key to enable HTTPS + h2
    REPORT_SLOW_SECONDS   approximate duration of the v2 slow download
"""

from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

# Allow running directly from a checkout without installing Hypercorn.
_SRC = Path(__file__).resolve().parents[2] / "src"
if _SRC.is_dir() and str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from apps import BrokenStandbyApp, ReportV1, ReportV2, SearchApp, SlowStartupApp  # noqa: E402

from hypercorn.app_wrappers import ASGIWrapper  # noqa: E402
from hypercorn.asyncio.run import worker_serve  # noqa: E402
from hypercorn.config import Config  # noqa: E402
from hypercorn.mount_manager import MountManager  # noqa: E402


def build_manager() -> MountManager:
    slow_seconds = float(os.environ.get("REPORT_SLOW_SECONDS", "6"))
    # Map the requested slow duration onto chunk count/delay (~16 KiB chunks,
    # the transfer is mostly delay-bound).
    delay = 0.25
    chunks = max(4, int(slow_seconds / delay))

    reports_v2 = ReportV2(stream_chunks=chunks, stream_delay=delay)
    reports_v1 = ReportV1()
    broken = BrokenStandbyApp()
    slow = SlowStartupApp()
    search = SearchApp()

    manager = MountManager(
        {
            # Ordered prefixes; "/reports" and "/search" keep the exact mount
            # path semantics of DispatcherMiddleware.
            "/reports": {
                "current": "v2-new",
                "versions": {
                    # The faulty release currently receiving create requests.
                    "v2-new": reports_v2,
                    # The configured standby / rollback version.
                    "v1-stable": reports_v1,
                    # Extra candidates for exercising failure/retry.
                    "v3-broken": broken,
                    "v4-slow": slow,
                },
            },
            "/search": {
                "current": "search-v1",
                "versions": {"search-v1": search},
            },
        },
        startup_timeout=float(os.environ.get("MOUNT_STARTUP_TIMEOUT", "10")),
        shutdown_timeout=30.0,
        drain_timeout=None,  # wait indefinitely for in-flight downloads
    )
    return manager


def build_config() -> Config:
    config = Config()
    config.bind = [os.environ.get("BIND", "127.0.0.1:8080")]
    config.errorlog = "-"
    config.accesslog = "-"
    config.loglevel = os.environ.get("LOG_LEVEL", "INFO")
    config.keep_alive_timeout = 10
    config.graceful_timeout = 60  # let slow downloads finish on SIGTERM
    config.shutdown_timeout = 30
    config.startup_timeout = 30

    control_socket = os.environ.get("MOUNT_CONTROL_SOCKET", "/tmp/hypercorn-mount-control.sock")
    config.mount_control_socket = control_socket
    config.mount_control_socket_mode = 0o600

    cert = os.environ.get("TLS_CERT")
    key = os.environ.get("TLS_KEY")
    if cert and key:
        config.certfile = cert
        config.keyfile = key
        print(f"[service] TLS enabled with {cert}", flush=True)

    print(
        f"[service] bind={config.bind[0]} control_socket={control_socket} "
        f"tls={bool(cert and key)}",
        flush=True,
    )
    return config


async def main() -> None:
    config = build_config()
    manager = build_manager()
    sockets = config.create_sockets()
    await worker_serve(ASGIWrapper(manager), config, sockets=sockets)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
