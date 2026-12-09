#!/usr/bin/env bash
# Start the UDS listen-path migration demo Hypercorn service.
#
# The process starts on the OLD listen set (an old primary + a shared path),
# exactly like the already-running service in the incident.  The new target set
# is submitted at runtime through ctl.sh / the control socket; this script never
# restarts the process.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Prefer an installed Hypercorn; fall back to the checked-out source tree.
if ! python3 -c 'import hypercorn' 2>/dev/null; then
  export PYTHONPATH="/workspace/src${PYTHONPATH:+:$PYTHONPATH}"
fi

export UDS_SWITCH_DIR="${UDS_SWITCH_DIR:-/tmp/hypercorn-uds-switch}"
mkdir -p "$UDS_SWITCH_DIR"

# Colon-separated STARTING (old) path set.  The shared path is carried into the
# target set by the operator and stays untouched for the whole migration.
export INITIAL_PATHS="${INITIAL_PATHS:-$UDS_SWITCH_DIR/old-primary.sock:$UDS_SWITCH_DIR/shared.sock}"
export PATH_CONTROL_SOCKET="${PATH_CONTROL_SOCKET:-$UDS_SWITCH_DIR/control.sock}"

# Keep the demo download long enough to overlap the switch (about 6 s).
export DOWNLOAD_CHUNKS="${DOWNLOAD_CHUNKS:-48}"
export DOWNLOAD_DELAY="${DOWNLOAD_DELAY:-0.12}"

echo "[run.sh] state dir : $UDS_SWITCH_DIR"
echo "[run.sh] initial   : $INITIAL_PATHS"
echo "[run.sh] control   : $PATH_CONTROL_SOCKET"
echo "[run.sh] tip       : ./ctl.sh status"

exec python3 "$SCRIPT_DIR/service.py" "$@"
