#!/usr/bin/env bash
# Runs several measured runs in order, with a fixed pause between them, and writes the report.
#
# Usage: load-test/campaign.sh <session-dir> <pause-seconds> <scenario>:<variant> ...
# Example, alternating versions: load-test/campaign.sh load-test/results/2027-01-02 120 \
#   ramping:baseline ramping:change ramping:baseline ramping:change ramping:baseline ramping:change
# Scenario parameters come from the environment, as in run.sh. A variant may have a file
# load-test/variants/<variant>.env with API_ARGS or RISK_ARGS; it is read in each run's subshell.
set -euo pipefail

SESSION=${1:?session directory}
PAUSE=${2:?pause between runs, in seconds}
shift 2
[ $# -gt 0 ] || { echo "give at least one scenario:variant" >&2; exit 2; }
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
mkdir -p "$SESSION"

index=$(find "$SESSION" -mindepth 1 -maxdepth 1 -type d | wc -l | tr -d ' ')
first=1
for item in "$@"; do
  scenario=${item%%:*}
  variant=${item#*:}
  if [ $first -eq 0 ]; then
    echo "[$(date +%H:%M:%S)] pause of ${PAUSE}s before the next run"
    sleep "$PAUSE"
  fi
  first=0
  index=$((index + 1))
  run_dir="$SESSION/$(printf '%02d' "$index")-$scenario-$variant"
  (
    variant_file="$ROOT/load-test/variants/$variant.env"
    if [ -f "$variant_file" ]; then
      set -a
      # shellcheck source=/dev/null
      . "$variant_file"
      set +a
    fi
    bash "$ROOT/load-test/run.sh" "$scenario" "$variant" "$run_dir"
  ) || echo "[$(date +%H:%M:%S)] run $run_dir failed; continuing"
done
echo "pause_between_runs_seconds: $PAUSE" >> "$SESSION/campaign.txt"
echo "runs: $*" >> "$SESSION/campaign.txt"
python "$ROOT/load-test/analyze.py" report "$SESSION" > "$SESSION/report.md"
cat "$SESSION/report.md"
