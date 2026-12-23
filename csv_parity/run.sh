#!/usr/bin/env bash
set -euo pipefail
umask 077
if [[ -n "${BACKTEST_DRIVE_CONFIG:-}" ]]; then
  export RCLONE_CONFIG="$(mktemp)"
  trap 'rm -f "$RCLONE_CONFIG"' EXIT
  printf '%s\n' "$BACKTEST_DRIVE_CONFIG" > "$RCLONE_CONFIG"
  unset BACKTEST_DRIVE_CONFIG BACKTEST_DRIVE_CREDENTIALS BACKTEST_PARITY_CONFIG
  if ! command -v rclone >/dev/null; then sudo apt-get install -y -qq rclone; fi
  python csv_parity/rclone_parity.py "$@"
elif [[ -n "${BACKTEST_DRIVE_CREDENTIALS:-}" && -n "${BACKTEST_PARITY_CONFIG:-}" ]]; then
  python csv_parity/parquet_csv_parity.py "$@"
else
  echo "Original BACKTEST_DRIVE_CONFIG is absent; no authorized alternative Drive credential configured."
  exit 1
fi
