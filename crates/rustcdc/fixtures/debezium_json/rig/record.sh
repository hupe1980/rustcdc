#!/usr/bin/env bash
# Records the debezium_json golden corpus: the same PostgreSQL changes captured by
# Debezium Server (into Redpanda) and by rustcdc (stdout, JSON), side by side on one
# publication and two slots.
#
#   cargo build -p rustcdc-server
#   crates/rustcdc/fixtures/debezium_json/rig/record.sh string   # decimal.handling.mode
#   crates/rustcdc/fixtures/debezium_json/rig/record.sh double
#
# Writes ../<mode>/debezium.jsonl (one {"topic","key","value"} per record, in topic
# order) and ../<mode>/rustcdc.jsonl (one rustcdc event per line).
set -euo pipefail

MODE="${1:?usage: record.sh string|double}"
RIG="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$RIG/../../../../.." && pwd)"
OUT="$RIG/../$MODE"
WORK="$(mktemp -d)"
NET="dbzrig-$$"
PG_IMAGE="${PG_IMAGE:-postgres:18-alpine}"
DBZ_IMAGE="${DBZ_IMAGE:-quay.io/debezium/server:3.6.0.Final}"
RP_IMAGE="${RP_IMAGE:-docker.redpanda.com/redpandadata/redpanda:v26.2.6}"
SERVER="$ROOT/target/debug/rustcdc"

cleanup() {
  [[ -n "${RUSTCDC_PID:-}" ]] && kill "$RUSTCDC_PID" 2>/dev/null || true
  docker rm -f "$NET-pg" "$NET-rp" "$NET-dbz" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

psql() { docker exec -i "$NET-pg" psql -v ON_ERROR_STOP=1 -q -U postgres -d postgres "$@"; }

mkdir -p "$OUT"
docker network create "$NET" >/dev/null
docker run -d --name "$NET-pg" --network "$NET" --network-alias postgres -p 55432:5432 \
  -e POSTGRES_PASSWORD=postgres "$PG_IMAGE" -c wal_level=logical >/dev/null
docker run -d --name "$NET-rp" --network "$NET" --network-alias redpanda "$RP_IMAGE" \
  redpanda start --mode dev-container --smp 1 \
  --kafka-addr 0.0.0.0:9092 --advertise-kafka-addr redpanda:9092 >/dev/null

until psql -c 'select 1' >/dev/null 2>&1; do sleep 1; done
psql < "$RIG/schema.sql"

sed "s#STATE_DIR#$WORK/state#" "$RIG/rustcdc.toml" > "$WORK/rustcdc.toml"
POSTGRES_PASSWORD=postgres "$SERVER" run --config-file "$WORK/rustcdc.toml" > "$WORK/rustcdc.out" 2> "$WORK/rustcdc.err" &
RUSTCDC_PID=$!

docker run -d --name "$NET-dbz" --network "$NET" -e DECIMAL_MODE="$MODE" \
  -v "$RIG/debezium.properties:/debezium/config/application.properties:ro" \
  "$DBZ_IMAGE" >/dev/null

# Both slots must exist, and both snapshots be done, before the streamed changes.
until [[ "$(psql -tAc "select count(*) from pg_replication_slots where active")" == 2 ]]; do sleep 1; done
until docker logs "$NET-dbz" 2>&1 | grep -q 'Starting streaming'; do sleep 1; done
until grep -q '"composite"' "$WORK/rustcdc.out"; do
  kill -0 "$RUSTCDC_PID" 2>/dev/null || { cat "$WORK/rustcdc.err" >&2; exit 1; }
  sleep 1
done
sleep 3

psql < "$RIG/stream.sql" >/dev/null
sleep 15

grep '^{' "$WORK/rustcdc.out" > "$OUT/rustcdc.jsonl"
: > "$WORK/debezium.raw"
for topic in dbz.public.types dbz.public.more_types dbz.public.toasty dbz.public.toasty_full dbz.public.nokey \
    dbz.public.composite dbz.message; do
  count="$(docker exec "$NET-rp" rpk topic describe "$topic" -p 2>/dev/null \
    | awk 'NR > 1 { n += $NF } END { print n + 0 }')"
  [[ "$count" -gt 0 ]] || continue
  docker exec "$NET-rp" rpk topic consume "$topic" -o start -n "$count" >> "$WORK/debezium.raw"
done
# rpk prints one JSON object per record, key and value as strings; a tombstone has no
# value and a null key no key. Normalise to one {"topic","key","value"} line each.
python3 -I - "$WORK/debezium.raw" > "$OUT/debezium.jsonl" <<'PY'
import json, sys
text = open(sys.argv[1]).read()
decoder, i = json.JSONDecoder(), 0
while i < len(text):
    if text[i].isspace():
        i += 1
        continue
    record, i = decoder.raw_decode(text, i)
    parse = lambda s: None if s in (None, "") else json.loads(s)
    print(json.dumps({"topic": record["topic"], "key": parse(record.get("key")),
                      "value": parse(record.get("value"))}, ensure_ascii=False))
PY
echo "recorded $(wc -l < "$OUT/debezium.jsonl") Debezium records and $(wc -l < "$OUT/rustcdc.jsonl") rustcdc events into $OUT"
