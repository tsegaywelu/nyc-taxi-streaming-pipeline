#!/bin/sh
# Start Kafka Connect, register the supplied sink, and keep the worker in scope.
set -eu

cd "$(dirname "$0")"
connect_url=http://localhost:8083
connector_name=Neo4jSinkConnectorJSONString
attempts=36
work_dir=$(mktemp -d)
connect_pid=

cleanup() {
    if [ -n "$connect_pid" ] && kill -0 "$connect_pid" 2>/dev/null; then
        kill "$connect_pid" 2>/dev/null || :
    fi
    rm -rf "$work_dir"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT

fail() {
    printf '%s\n' "$*" >&2
    exit 1
}

http_status() {
    curl --silent --show-error --connect-timeout 2 --max-time 5 \
        --output "$work_dir/response.json" --write-out '%{http_code}' "$@"
}

worker_alive() {
    kill -0 "$connect_pid" 2>/dev/null ||
        fail "Kafka Connect exited. Check the first error in the worker logs."
}

/etc/confluent/docker/run &
connect_pid=$!

printf '%s\n' "Waiting for Kafka Connect on port 8083..."
i=0
while :; do
    worker_alive
    status=$(http_status "$connect_url/connectors" 2>/dev/null) || status=000
    [ "$status" = 200 ] && break
    i=$((i + 1))
    [ "$i" -lt "$attempts" ] ||
        fail "Kafka Connect did not start (last HTTP status: $status). Check the first worker error."
    sleep 3
done

# Replace only the cleanup policy, and bound each Kafka AdminClient request.
printf 'request.timeout.ms=5000\ndefault.api.timeout.ms=15000\n' > "$work_dir/admin.properties"
for topic in _connect-offsets _connect-configs _connect-status; do
    kafka-configs --bootstrap-server kafka-service:29092 \
        --command-config "$work_dir/admin.properties" --alter --topic "$topic" \
        --add-config cleanup.policy=compact ||
        fail "Could not configure Kafka Connect internal topic $topic."
done

status=$(http_status -X POST "$connect_url/connectors" \
    -H 'Content-Type: application/json' --data-binary @sink.neo4j.json) ||
    fail "Could not contact the Kafka Connect registration endpoint."
case "$status" in
    200|201) ;;
    409) printf '%s\n' "Connector registration returned HTTP 409; checking the named connector." ;;
    *) fail "Connector registration failed (HTTP $status). Check the worker logs." ;;
esac

i=0
while :; do
    worker_alive
    status=$(http_status "$connect_url/connectors/$connector_name/status" 2>/dev/null) || status=000
    if [ "$status" = 200 ]; then
        states=$(grep -Eo '"state"[[:space:]]*:[[:space:]]*"[A-Z_]+"' "$work_dir/response.json" |
            sed -E 's/.*"([A-Z_]+)"$/\1/' || :)
        if printf '%s\n' "$states" | grep -qx FAILED; then
            fail "The connector or a task failed. Check the worker logs."
        fi
        # One state belongs to the connector; at least one must belong to a task.
        running=$(printf '%s\n' "$states" | grep -cx RUNNING || :)
        if [ "$running" -ge 2 ] && ! printf '%s\n' "$states" | grep -qvx RUNNING; then
            break
        fi
    fi
    i=$((i + 1))
    [ "$i" -lt "$attempts" ] ||
        fail "The connector and its tasks did not become ready (last HTTP status: $status)."
    sleep 3
done

printf '%s\n' "Neo4j sink connector and tasks are running."
wait "$connect_pid"
