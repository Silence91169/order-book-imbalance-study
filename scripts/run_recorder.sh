#!/bin/zsh
# Start the recorder, keeping the Mac awake while it runs.
#   caffeinate -i : prevent idle sleep      -s : prevent system sleep while on AC power
# The Mac must stay plugged in with the lid open (closing the lid sleeps a laptop without an external display).
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"
exec caffeinate -i -s uv run --frozen python -m obi.collector --config config/recorder.toml "$@"
