#!/usr/bin/env bash
# Own a private loopback network. No sockets or database addresses from the host.
set -euo pipefail
case "${1:-}" in
  smoke|matrix) mode=$1 ;;
  *) echo "usage: scripts/sustained-load.sh smoke|matrix" >&2; exit 2 ;;
esac
[[ $# == 1 ]] || exit 2
image=$(docker build -q -f scripts/load/Dockerfile .)
mkdir -p target
out=$(mktemp -d "$PWD/target/load.XXXXXXXX")
echo "Evidence: $out"
pg="" kafka="" runner=""
cleanup() {
  if [[ -n "$kafka" ]]; then docker unpause "$kafka" >/dev/null 2>&1 || true; fi
  for id in "$runner" "$kafka" "$pg"; do
    if [[ -n "$id" ]]; then docker rm -fv "$id" >/dev/null 2>&1 || true; fi
  done
}
trap cleanup EXIT
trap 'exit 130' INT TERM
tag() { awk -v engine="$1" '$1==engine {print $2}' crates/rustcdc/tests/support/matrix.txt; }
pg_version=$(tag postgres)
kafka_version=$(tag kafka)
POSTGRES_PASSWORD=$(openssl rand -hex 24)
export POSTGRES_PASSWORD
pg=$(docker run --network none --hostname localhost --memory 2g -d -e POSTGRES_PASSWORD -e POSTGRES_DB=bench "postgres:$pg_version" \
  -c wal_level=logical -c max_slot_wal_keep_size=2048)
kafka=$(docker run --network "container:$pg" --memory 3g -d \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093 \
  -e KAFKA_LISTENERS=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:9092 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false "apache/kafka:$kafka_version")
runner=$(docker run --network "container:$pg" --memory 4g --pids-limit 512 -d \
  --mount "type=bind,src=$PWD/scripts/load,dst=/load,readonly" \
  --mount "type=bind,src=$out,dst=/out" -e POSTGRES_PASSWORD "$image" \
  python -Bu /load/trial.py "$mode" "$pg_version" "$kafka_version")
# The worker cannot reach Docker. Only this process can pause its own broker.
docker logs -f "$runner" &
follow=$!
end=$((SECONDS+2400))
while [[ $(docker inspect -f '{{.State.Running}}' "$runner") == true ]]; do
  if ((SECONDS >= end)); then echo 'suite timeout' >&2; exit 1; fi
  if [[ -f "$out/pause" ]]; then
    rm "$out/pause"
    docker pause "$kafka" >/dev/null
    touch "$out/paused"
    sleep 4
    docker unpause "$kafka" >/dev/null
    touch "$out/resumed"
  fi
  sleep 0.25
done
wait "$follow"
[[ $(docker wait "$runner") == 0 ]]
python3 scripts/load/report.py "$out"
