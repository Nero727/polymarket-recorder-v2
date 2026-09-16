#!/usr/bin/env bash
# QMS #80 r8: run as ubuntu, not root. Python owns cleanup and the verdict.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec /opt/recorder_v2/venv/bin/python3 ./onbox_gate.py tests
