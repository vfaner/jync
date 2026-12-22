#!/usr/bin/env bash
#
# Runs the env-gated performance regression benchmarks against a real PostgreSQL server
# and writes their [BENCH ...] lines to a log file. Not part of the default test suite or
# CI: results depend on the machine and database layout, so compare runs on the same host.
#
# Required env:
#   JYNC_BENCH_PG_URL       JDBC URL of a PostgreSQL database the account may create/drop tables in
#   JYNC_BENCH_PG_PASSWORD  password for that account
# Optional env:
#   JYNC_BENCH_PG_USER (jync_app), JYNC_BENCH_PG_SCHEMA (public)
#   JYNC_BENCH_ROWS (20000), JYNC_BENCH_PAYLOAD (256)
#   JYNC_BENCH_ETL_ROWS (20000), JYNC_BENCH_ETL_PAYLOAD (256)
#   JYNC_PGBIN_IT_SRC_URL / JYNC_PGBIN_IT_DST_URL (+ TYPE/USER/PASSWORD/SCHEMA/JAR):
#       when both URLs are set, also runs PgBinaryCopyExtendedBenchmarkIT
#   JYNC_PGBIN_BENCH_ROWS (10000)
#   JYNC_BENCH_BASELINE (docs/performance-baseline.json)
#   JYNC_BENCH_MAX_REGRESSION_PCT (baseline maxRegressionPercent, default 30)
#
# Usage: scripts/performance-regression.sh [--save-baseline] [log-file]
#   --save-baseline  update the baseline JSON from this run instead of comparing
#
set -euo pipefail

cd "$(dirname "$0")/.."

MVN="${MVN:-mvn}"
PYTHON="${PYTHON:-python3}"
SAVE_BASELINE=0
while [[ $# -gt 0 && "$1" == --* ]]; do
    case "$1" in
        --save-baseline) SAVE_BASELINE=1; shift ;;
        -h|--help) sed -n '1,30p' "$0"; exit 0 ;;
        *) echo "Unknown option: $1" >&2; exit 2 ;;
    esac
done
: "${JYNC_BENCH_PG_URL:?set JYNC_BENCH_PG_URL to a PostgreSQL JDBC URL}"
: "${JYNC_BENCH_PG_PASSWORD:?set JYNC_BENCH_PG_PASSWORD for the benchmark database}"

export JYNC_BENCH_PG_URL
export JYNC_BENCH_PG_PASSWORD
export JYNC_BENCH_PG_USER="${JYNC_BENCH_PG_USER:-jync_app}"
export JYNC_BENCH_PG_SCHEMA="${JYNC_BENCH_PG_SCHEMA:-public}"
export JYNC_BENCH_ROWS="${JYNC_BENCH_ROWS:-20000}"
export JYNC_BENCH_PAYLOAD="${JYNC_BENCH_PAYLOAD:-256}"
export JYNC_BENCH_ETL_ROWS="${JYNC_BENCH_ETL_ROWS:-20000}"
export JYNC_BENCH_ETL_PAYLOAD="${JYNC_BENCH_ETL_PAYLOAD:-256}"

OUT="${1:-target/performance-regression-$(date +%Y%m%d-%H%M%S).log}"
BASELINE="${JYNC_BENCH_BASELINE:-docs/performance-baseline.json}"
mkdir -p "$(dirname "$OUT")"

TESTS="IncrementalParallelBenchmarkIT,EtlBatchParallelBenchmarkIT"
if [[ -n "${JYNC_PGBIN_IT_SRC_URL:-}" && -n "${JYNC_PGBIN_IT_DST_URL:-}" ]]; then
    TESTS="${TESTS},PgBinaryCopyExtendedBenchmarkIT"
else
    echo "SKIP PgBinaryCopyExtendedBenchmarkIT — set JYNC_PGBIN_IT_SRC_URL and JYNC_PGBIN_IT_DST_URL" | tee "$OUT"
fi
PRODUCT_ENV_FOUND=0
for var in JYNC_MYSQL8_IT_URL JYNC_MYSQL57_IT_URL JYNC_MARIADB_IT_URL \
        JYNC_ORACLE_IT_URL JYNC_DM_IT_URL JYNC_YASHAN_IT_URL JYNC_SQLSERVER_IT_URL; do
    if [[ -n "${!var:-}" ]]; then
        PRODUCT_ENV_FOUND=1
    fi
done
if [[ "${PRODUCT_ENV_FOUND}" == "1" ]]; then
    TESTS="${TESTS},SameInstanceProductBenchmarkIT"
fi

echo "Performance regression benchmark" | tee -a "$OUT"
echo "  database: ${JYNC_BENCH_PG_URL} schema=${JYNC_BENCH_PG_SCHEMA} user=${JYNC_BENCH_PG_USER}" | tee -a "$OUT"
echo "  tests: ${TESTS}" | tee -a "$OUT"
echo "  baseline: ${BASELINE}" | tee -a "$OUT"
echo "  log: ${OUT}" | tee -a "$OUT"
echo | tee -a "$OUT"

"${MVN}" -Dtest="${TESTS}" test 2>&1 | tee -a "$OUT"

echo | tee -a "$OUT"
echo "Benchmark lines:" | tee -a "$OUT"
grep -E '\[BENCH ' "$OUT" || true

echo | tee -a "$OUT"
if ! command -v "${PYTHON}" >/dev/null 2>&1; then
    echo "WARN ${PYTHON} not found; skipping baseline save/compare" | tee -a "$OUT"
    exit 0
fi
if [[ "${SAVE_BASELINE}" == "1" ]]; then
    "${PYTHON}" scripts/performance-baseline.py save --log "$OUT" --baseline "$BASELINE" \
        2>&1 | tee -a "$OUT"
elif [[ -f "${BASELINE}" ]]; then
    COMPARE_ARGS=(compare --log "$OUT" --baseline "$BASELINE")
    if [[ -n "${JYNC_BENCH_MAX_REGRESSION_PCT:-}" ]]; then
        COMPARE_ARGS+=(--max-regression "${JYNC_BENCH_MAX_REGRESSION_PCT}")
    fi
    "${PYTHON}" scripts/performance-baseline.py "${COMPARE_ARGS[@]}" 2>&1 | tee -a "$OUT"
else
    echo "WARN baseline ${BASELINE} not found; skipping comparison (use --save-baseline)" \
        | tee -a "$OUT"
fi
