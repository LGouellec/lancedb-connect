#!/usr/bin/env bash
# End-to-end smoke test for the LanceDB sink connector:
#   1. builds and starts the docker-compose stack (Kafka + a Connect worker with the connector),
#   2. creates the "items" topic and registers connectors/lancedb-sink.json as connector "lancedb-sink",
#   3. produces N JSON records with a 4-dimension vector to the "items" topic,
#   4. waits until the connector's consumer group has committed every record (the task only
#      commits offsets after the rows are durably written to LanceDB) and checks the table exists.
#
# Usage: ./test.sh [num-records]     (default 20)
# Env:   KEEP=1 leaves the stack running afterwards; otherwise it is stopped on exit.
#        COMPOSE overrides the compose command (default: "docker compose", else "podman compose").
set -euo pipefail

cd "$(dirname "$0")"

if [ -z "${COMPOSE:-}" ]; then
    if command -v docker >/dev/null 2>&1; then
        COMPOSE="docker compose"
    elif command -v podman >/dev/null 2>&1; then
        COMPOSE="podman compose"
    else
        echo "neither docker nor podman found; set COMPOSE to your compose command" >&2
        exit 1
    fi
fi
# Word-splitting is intended: COMPOSE is a command plus its subcommand.
compose() { $COMPOSE "$@"; }
NUM_RECORDS="${1:-20}"
CONNECTOR=lancedb-sink
TOPIC=items
CONNECT_URL=http://localhost:8083

log() { printf '\n==> %s\n' "$*"; }

fail() {
    printf '\nFAILED: %s\n' "$*" >&2
    curl -fs "$CONNECT_URL/connectors/$CONNECTOR/status" >&2 || true
    echo >&2
    compose logs --tail=80 connect >&2 || true
    exit 1
}

cleanup() {
    if [ "${KEEP:-0}" != "1" ]; then
        log "Stopping the stack (set KEEP=1 to leave it running)"
        compose down
    fi
}
trap cleanup EXIT

# Retries "$@" once a second for up to $1 seconds.
wait_for() {
    local timeout=$1
    shift
    for _ in $(seq "$timeout"); do
        if "$@"; then return 0; fi
        sleep 1
    done
    return 1
}

log "Building and starting the stack (the first build compiles LanceDB from source; expect 15-30 min)"
compose up -d --build --wait

# Create the topic before the connector subscribes to it; otherwise the sink's consumer may only
# notice it on its next metadata refresh (metadata.max.age.ms, 5 minutes by default).
log "Creating topic '$TOPIC'"
compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --if-not-exists --topic "$TOPIC" >/dev/null

log "Registering connector '$CONNECTOR'"
curl -fsS -X PUT -H 'Content-Type: application/json' \
    --data @connectors/lancedb-sink.json \
    "$CONNECT_URL/connectors/$CONNECTOR/config" >/dev/null

task_running() {
    curl -fs "$CONNECT_URL/connectors/$CONNECTOR/status" \
        | grep -o '"tasks":\[[^]]*\]' | grep -q '"state":"RUNNING"'
}
wait_for 60 task_running || fail "connector task did not reach RUNNING"

log "Producing $NUM_RECORDS records to topic '$TOPIC'"
for i in $(seq "$NUM_RECORDS"); do
    printf '{"id": %d, "title": "item %d", "price": %d.5, "vector": [%d.0, %d.1, %d.2, %d.3]}\n' \
        "$i" "$i" "$i" "$i" "$i" "$i" "$i"
done | compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 --topic "$TOPIC"

# Sink connectors consume as group "connect-<connector name>".
committed_all() {
    compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server localhost:9092 --describe --group "connect-$CONNECTOR" 2>/dev/null \
        | awk -v topic="$TOPIC" -v want="$NUM_RECORDS" '
            $2 == topic { committed += $4; lag += $6 }
            END { exit !(committed >= want && lag == 0) }'
}
log "Waiting for the connector to write and commit every record"
wait_for 120 committed_all || fail "connector did not commit all $NUM_RECORDS records"
task_running || fail "connector task is no longer RUNNING"

ls -d "lancedb-data/$TOPIC.lance" >/dev/null 2>&1 || fail "table directory lancedb-data/$TOPIC.lance was not created"

log "OK: $NUM_RECORDS records written to LanceDB table '$TOPIC' (kafka-connect-lancedb-sink/docker/lancedb-data/$TOPIC.lance)"

python3 -m venv .venv
source ./.venv/bin/activate
pip install lancedb pandas numpy

if python3 -c 'import lancedb' 2>/dev/null; then
    python3 - "$TOPIC" <<'EOF'
import sys
import lancedb

table = lancedb.connect("lancedb-data").open_table(sys.argv[1])
print(f"row count (via Python lancedb): {table.count_rows()}")
print(table.search([1.0, 1.1, 1.2, 1.3]).limit(3).to_list())
EOF
else
    echo "(Install the 'lancedb' Python package to also print the row count and a sample vector search.)"
    exit 1
fi

deactivate

docker compose down -v

rm -rf ./.venv
rm -rf lancedb-data