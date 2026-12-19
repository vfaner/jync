#!/usr/bin/env bash
#
# Verifies the optional UPDATE before-image feature (KafkaTarget.includeBefore).
#
# 1) Unit contract/folding/guard/precheck tests (always).
# 2) Real MySQL binlog -> real Kafka (Docker) with includeBefore=true.
# 3) Real SQL Server CDC op=3 full-row read -> SqlServerTxFold before images (Docker).
# 4) Real PostgreSQL 16 pgoutput REPLICA IDENTITY FULL UPDATE before (Docker).
#
# Env-gated real databases without a Docker-only runner here:
#   Oracle/达梦 LogMiner: verify ALL COLUMN LOGGING and UPDATE WHERE old image with
#     SELECT * FROM V$LOGMNR_CONTENTS / real LogMiner IT.
#   PostgreSQL/金仓: ALTER TABLE <table> REPLICA IDENTITY FULL; run PgStreamingConsumerIT
#     for PostgreSQL or the Kingbase logical CDC IT.
#   YashanDB YStream: enable (ALL) COLUMNS supplemental logging; run YStream IT.
# The default-off regression is covered by the unit command below.
#
set -euo pipefail

cd "$(dirname "$0")/.."

MVN="${MVN:-mvn}"
DOCKER_API_VERSION="${DOCKER_API_VERSION:-1.44}"
MVN_ARGS=(-q test "-Dapi.version=${DOCKER_API_VERSION}" "-Dapp.tls.enabled=false")
RUN=0
SKIP=0

say() { printf '%s\n' "$*"; }

run_test() {
    local name="$1"
    say ""
    say "RUN  ${name}"
    "${MVN}" "${MVN_ARGS[@]}" "-Dtest=${name}"
    RUN=$((RUN + 1))
}

skip_test() {
    say ""
    say "SKIP ${1} — ${2}"
    SKIP=$((SKIP + 1))
}

say "Jync before-image verification (Docker API ${DOCKER_API_VERSION}, Maven: ${MVN})"

say ""
say "RUN  before-image unit suite"
"${MVN}" -q test "-Dapi.version=${DOCKER_API_VERSION}" "-Dapp.tls.enabled=false" "-Dtest=KafkaEventCodecTest,KafkaSourceDecoderTest,KafkaCdcTargetTransactionTest,RocketMqCdcTargetTransactionTest,KafkaFanoutApplierTest,RocketMqFanoutApplierTest,KafkaTargetServiceTest,KafkaTargetViewTest,CdcTransactionBufferTest,CdcRuntimeStatsTest,SqlServerTxFoldTest,SqlServerCdcRowReaderTest,SqlRedoParserTest,SyncPrecheckServiceTest"
RUN=$((RUN + 1))

if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    # Real MySQL 8 FULL binlog -> Jync -> real Kafka broker (update event must contain before).
    run_test MysqlToKafkaIT
    # Real SQL Server 2022 CDC: op=3 full reader + fold before images.
    run_test SqlServerCdcFoldContainerIT
    # Real PostgreSQL 16 pgoutput REPLICA IDENTITY FULL: update carries before.
    run_test PgStreamingConsumerIT
else
    skip_test "MysqlToKafkaIT,SqlServerCdcFoldContainerIT,PgStreamingConsumerIT" \
        "Docker is unavailable; start Docker or run these ITs against real databases"
fi

say ""
say "Done: ${RUN} test command(s) run, ${SKIP} skipped."
say "Manual capability reminders for the remaining real sources:"
say "  MySQL:      SHOW VARIABLES LIKE 'binlog_row_image'; -- FULL required"
say "  PostgreSQL: SELECT relname, relreplident FROM pg_class WHERE relname IN (...); -- 'f' = FULL"
say "  Oracle/DM:  check ALL COLUMN supplemental logging / DM RLOG_APPEND_LOGIC=2"
say "  SQL Server: capture instance must include every synchronized column"
say "  YashanDB:   (ALL) COLUMNS supplemental logging on every selected table"
