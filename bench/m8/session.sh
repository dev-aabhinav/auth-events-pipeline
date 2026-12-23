#!/usr/bin/env bash
# M8 long session: scheduled scenarios on top of the always-on normal traffic
# (the `simulator` service, 20 visits/min). All data is synthetic.
#
#   bench/m8/session.sh START_UTC HOURS LOGFILE
#   e.g. bench/m8/session.sh 2026-12-23T12:45:00Z 4 bench/results/.../session_log.tsv
#
# Every hour, counted from START (which should be on a quarter hour so the
# 15-minute runs line up):
#   +05..+15  spike: 10x the normal rate for 10 minutes (one peak run per hour)
#   +35       brute-force for 1 minute (odd hours: the last attempt succeeds)
#   +50       spray for 2 minutes (hour 2 only)
# The log has one line per scenario: start and end (UTC), mode, seed, output.
set -euo pipefail
start_epoch=$(date -u -d "$1" +%s)
hours=$2
log=$3
cd "$(dirname "$0")/../.."
printf 'started_utc\tfinished_utc\tmode\tseed\toutput\n' > "$log"

sleep_until() {  # absolute epoch seconds
  local now; now=$(date -u +%s)
  if (( $1 > now )); then sleep $(( $1 - now )); fi
}

scenario() {  # at_epoch mode seed extra-args...
  local at=$1 mode=$2 seed=$3; shift 3
  sleep_until "$at"
  local began; began=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  local out
  out=$(docker compose run --rm -T simulator run --mode "$mode" --seed "$seed" "$@" 2>&1 | tail -1)
  printf '%s\t%s\t%s\t%s\t%s\n' "$began" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$mode" "$seed" "$out" >> "$log"
}

for (( h = 0; h < hours; h++ )); do
  base=$(( start_epoch + h * 3600 ))
  scenario $(( base + 5 * 60 )) spike $(( 100 + h )) --minutes 10
  if (( h % 2 == 1 )); then
    scenario $(( base + 35 * 60 )) brute-force $(( 200 + h )) --minutes 1 --success
  else
    scenario $(( base + 35 * 60 )) brute-force $(( 200 + h )) --minutes 1
  fi
  if (( h == 1 )); then
    scenario $(( base + 50 * 60 )) spray 300 --minutes 2
  fi
done
sleep_until $(( start_epoch + hours * 3600 ))
printf 'session end\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> "$log"
