#!/bin/sh
set -eu
code_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
exec python3 -B "$code_dir/replay.py" "$@"
