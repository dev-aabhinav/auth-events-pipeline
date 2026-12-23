#!/bin/bash
# Each mutation alone; the summary integration tests must fail; then restore.
cd "$(dirname "$0")/../../.."  # repository root
BAK=$(mktemp)
run() { # file, python-replace-old, new, label
  cp "$1" "$BAK"
  python3 -c "
import sys; p=sys.argv[1]; s=open(p).read(); old=sys.argv[2]; assert old in s, 'pattern missing'; open(p,'w').write(s.replace(old, sys.argv[3]))" "$1" "$2" "$3" || { echo "SKIP $4"; return; }
  echo "### $4"
  .venv/bin/pytest -q -m integration tests/integration/test_summaries.py 2>&1 | grep -E "^FAILED|passed|failed" | sed 's/ - .*//' | head -5
  cp "$BAK" "$1"
}
run_all_trunc() { cp sql/summaries/summary_logins_hourly.sql "$BAK"; sed -i "s/date_trunc('hour', event_time, 'UTC')/date_trunc('hour', event_time)/g" sql/summaries/summary_logins_hourly.sql; echo '### hourly: 2-argument date_trunc (session time zone), both occurrences'; .venv/bin/pytest -q -m integration tests/integration/test_summaries.py 2>&1 | grep -E '^FAILED|passed|failed' | sed 's/ - .*//'; cp "$BAK" sql/summaries/summary_logins_hourly.sql; }; run_all_trunc
run sql/summaries/suspicious_activity.sql "RANGE BETWEEN %(bf_window)s::interval PRECEDING AND CURRENT ROW" "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW" "brute force: whole day instead of a 10-minute window"
run sql/summaries/suspicious_activity.sql "AND g.event_time BETWEEN f.event_time - %(spray_window)s::interval AND f.event_time" "AND g.event_time <= f.event_time" "spray: no 1-hour window"
run pipeline/summaries.py 'conn.execute("SELECT pg_advisory_unlock(%s)", (SUMMARY_LOCK_ID,))' 'pass' "lock never released"
run pipeline/summaries.py '                conn.execute(
                    sql.SQL(
                        "DELETE FROM {} WHERE event_date BETWEEN %(first_day)s AND %(last_day)s"
                    ).format(sql.Identifier(table)),
                    params,
                )' '                pass' "no DELETE before INSERT"
run sql/summaries/suspicious_activity.sql "       AND error IS DISTINCT FROM 'user_disabled'
" "" "rules count user_disabled failures again (the live false positive)"
