#!/usr/bin/env bash
# Start the reports+search Hypercorn service with the mount control socket.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Prefer an installed Hypercorn; fall back to the checked-out source tree.
if ! python3 -c 'import hypercorn' 2>/dev/null; then
  export PYTHONPATH="/workspace/src${PYTHONPATH:+:$PYTHONPATH}"
fi

export MOUNT_CONTROL_SOCKET="${MOUNT_CONTROL_SOCKET:-/tmp/hypercorn-mount-control.sock}"
export BIND="${BIND:-127.0.0.1:8080}"

exec python3 "$SCRIPT_DIR/service.py" "$@"
