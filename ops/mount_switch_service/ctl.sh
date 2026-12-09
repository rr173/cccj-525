#!/usr/bin/env bash
# Operator CLI for inspecting and switching mounted application versions.
#
# Examples:
#   ./ctl.sh list
#   ./ctl.sh list --json
#   ./ctl.sh switch reports v1-stable --json
#   ./ctl.sh switch reports v1-stable --wait --json
#   ./ctl.sh wait reports --timeout 30
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if ! python3 -c 'import hypercorn' 2>/dev/null; then
  export PYTHONPATH="/workspace/src${PYTHONPATH:+:$PYTHONPATH}"
fi

SOCKET="${MOUNT_CONTROL_SOCKET:-/tmp/hypercorn-mount-control.sock}"

exec python3 -m hypercorn.mount_cli --socket "$SOCKET" "$@"
