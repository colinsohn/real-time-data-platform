#!/usr/bin/env bash
# One command from a clone; dependency downloads are the only network use.
set -euo pipefail
if [ "$#" -ne 1 ]; then
  echo 'Usage: bash scripts/reproduce.sh /absolute/path/to/new-receipt.json' >&2
  exit 2
fi
project_root="$(cd "$(dirname "$0")/.." && pwd)"
receipt_path="$1"
case "$receipt_path" in /*) ;; *) echo 'Receipt path must be absolute' >&2; exit 2;; esac
if [ -e "$receipt_path" ]; then echo 'Receipt already exists; choose a new path' >&2; exit 2; fi
repro_env="$(mktemp -d "${TMPDIR:-/tmp}/portfolio-reproduce.XXXXXXXX")"
trap 'rm -rf "$repro_env"' EXIT
python3 -m venv "$repro_env/venv"
"$repro_env/venv/bin/python" -m pip install -r "$project_root/requirements.txt"
"$repro_env/venv/bin/python" -B "$project_root/scripts/verify_release.py" --output "$receipt_path"
