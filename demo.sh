#!/usr/bin/env bash
# Sort 1 GB on this machine with the program we used for 100 TB, and check the result. Arguments go to `gruesort demo`.
# Installs into .venv here and nowhere else. Needs Python 3.11+ (with venv) and a C++ compiler.
set -euo pipefail
cd "$(dirname "$0")"
WHEELS=${GRUE_WHEELS:-https://github.com/flockscale/gruesort/releases/expanded_assets/v0.1.0}  # where pip finds grue
if [ ! -x .venv/bin/gruesort ]; then
  for py in ${PYTHON:-python3 python3.14 python3.13 python3.12 python3.11}; do
    "$py" -c 'import sys; sys.exit(sys.version_info < (3, 11))' 2>/dev/null && break || py=
  done
  [ -n "$py" ] || { echo "Python 3.11 or later is needed. To choose one: PYTHON=/path/to/python3.12 ./demo.sh" >&2; exit 1; }
  command -v c++ >/dev/null || { echo "A C++ compiler is needed: 'sudo apt install build-essential python3-dev' or 'xcode-select --install'" >&2; exit 1; }
  echo "installing gruesort and grue into $PWD/.venv"
  "$py" -m venv .venv
  .venv/bin/pip install -q --disable-pip-version-check --find-links "$WHEELS" .
fi
exec .venv/bin/gruesort demo "$@"
