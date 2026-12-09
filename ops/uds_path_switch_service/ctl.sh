#!/usr/bin/env bash
# Operator CLI for the UDS listen-path-set migration.
#
# Examples:
#   ./ctl.sh status --json
#   ./ctl.sh apply /tmp/hypercorn-uds-switch/shared.sock \
#                  /tmp/hypercorn-uds-switch/new-primary.sock \
#                  /tmp/hypercorn-uds-switch/new-secondary.sock --json
#   ./ctl.sh apply --file target-paths.example.txt
#   PATH_CONTROL_SOCKET=/tmp/other/control.sock ./ctl.sh health
#
# The apply arguments are the COMPLETE target collection: every path in it is
# effective after a successful operation, and at least one must be a path that
# is currently active (the shared migration path).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if ! python3 -c 'import hypercorn' 2>/dev/null; then
  export PYTHONPATH="/workspace/src${PYTHONPATH:+:$PYTHONPATH}"
fi

SOCKET="${PATH_CONTROL_SOCKET:-${HYPERCORN_PATH_CONTROL_SOCKET:-/tmp/hypercorn-uds-switch/control.sock}}"

exec python3 -m hypercorn.path_cli --socket "$SOCKET" "$@"
