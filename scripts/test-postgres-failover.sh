#!/usr/bin/env bash
# Two postmasters in one disposable container. Only the fixture changes replication.
set -euo pipefail
bin=${RUSTCDC_BIN:-target/debug/rustcdc}
# The server reads every exported RUSTCDC_ variable as a setting.
export -n RUSTCDC_BIN
tag=${PG_TEST_TAG:-$(awk '$1=="postgres" {print $2}' crates/rustcdc/tests/support/matrix.txt)}
tmp=$(mktemp -d)
pg=""
cleanup() {
  if [[ -n "$pg" ]]; then docker rm -f "$pg" >/dev/null || true; fi
  rm -rf "$tmp"
}
trap cleanup EXIT
export PG_FIXTURE_PASSWORD=sentinel_password
pg=$(docker run -d --rm -p 127.0.0.1::5432 -p 127.0.0.1::5433 \
  -e POSTGRES_PASSWORD="$PG_FIXTURE_PASSWORD" "postgres:$tag" -c wal_level=logical)
sql() {
  docker exec -u postgres "$pg" psql -XAtq -h 127.0.0.1 -p "$1" -v ON_ERROR_STOP=1 -c "$2"
}
wait_sql() {
  for _ in {1..120}; do
    if [[ $(sql "$1" "$2" 2>/dev/null) == t ]]; then return; fi
    sleep .5
  done
  echo "Timed out on port $1 waiting for $2" >&2
  return 1
}
configure() {
  local port
  port=$(docker port "$pg" "$1/tcp" | cut -d: -f2)
  cat >"$tmp/cdc.toml" <<TOML
api_version="v1"
[source]
require_primary=true
[source.postgres]
host="127.0.0.1"
port=$port
user="postgres"
password={env="PG_FIXTURE_PASSWORD"}
database="postgres"
replication_slot_name="sentinel_logical"
publication_name="sentinel_pub"
failover_slot=true
[source.postgres.transport]
mode="plaintext"
[sink]
type="stdout"
[state]
dir="$tmp/state"
TOML
}
probe() {
  local status=0
  "$bin" doctor pipeline -c "$tmp/cdc.toml" --json >"$tmp/report" 2>"$tmp/errors" || status=$?
  # stdout is unsupported as a doctor destination.
  [[ $status == 1 && ! -s "$tmp/errors" ]]
  if grep -q sentinel "$tmp/report"; then echo 'identifier leaked' >&2; return 1; fi
  for code in "$@"; do
    jq -e --arg code "$code" 'any(.[]; .code == $code)' "$tmp/report" >/dev/null || {
      echo "missing $code" >&2
      jq -r '.[].code' "$tmp/report" >&2
      return 1
    }
    echo "$tag $code"
  done
}
wait_sql 5432 'SELECT true'
configure 5432
sql 5432 'CREATE TABLE orders(id int primary key); CREATE PUBLICATION sentinel_pub FOR TABLE orders'
sql 5432 "SELECT pg_create_logical_replication_slot('sentinel_logical','pgoutput')" >/dev/null
position() { sql 5432 "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='sentinel_logical'"; }
before=$(position)
if (( ${tag%%-*} < 17 )); then
  probe postgres_failover_unsupported
  exit
fi
probe postgres_failover_disabled
sed 's/mode="plaintext"/mode="tls"/' "$tmp/cdc.toml" >"$tmp/tls"
mv "$tmp/tls" "$tmp/cdc.toml"
probe postgres_failover_unknown postgres_slot_unknown
configure 5432
status=0
timeout -k 5 15 "$bin" run -c "$tmp/cdc.toml" >"$tmp/run" 2>&1 || status=$?
if [[ $status != 1 ]] || ! grep -q failover_slot "$tmp/run"; then
  echo "unexpected startup result (status $status)" >&2
  exit 1
fi
[[ -n "$before" && $(position) == "$before" ]]
sql 5432 "SELECT pg_drop_replication_slot('sentinel_logical')"
docker exec -u postgres "$pg" pg_basebackup -c fast -h 127.0.0.1 -D /tmp/replica -R -C -S sentinel_physical
docker exec -i -u postgres "$pg" sh -c 'cat >> /tmp/replica/postgresql.auto.conf' <<'CONF'
port=5433
primary_conninfo='host=127.0.0.1 port=5432 dbname=postgres user=postgres'
hot_standby_feedback=on
CONF
docker exec -u postgres "$pg" pg_ctl -D /tmp/replica -l /tmp/standby.log -w start
wait_sql 5432 "SELECT active FROM pg_replication_slots WHERE slot_name='sentinel_physical'"
sql 5432 "SELECT pg_create_logical_replication_slot('sentinel_logical','pgoutput',false,false,true)" >/dev/null
sed 's/failover_slot=true/failover_slot=false/' "$tmp/cdc.toml" >"$tmp/ordinary"
mv "$tmp/ordinary" "$tmp/cdc.toml"
probe postgres_failover_unlisted
configure 5432
set_slots() {
  sql 5432 "ALTER SYSTEM SET synchronized_standby_slots='$1'"
  sql 5432 'SELECT pg_reload_conf()' >/dev/null
  wait_sql 5432 "SELECT current_setting('synchronized_standby_slots')='$1'"
}
set_slots 'sentinel_physical, sentinel_missing'
probe postgres_failover_physical_unready
set_slots sentinel_physical
probe postgres_failover_primary_configured
configure 5433
probe postgres_primary_required postgres_failover_sync_off
status=0
timeout -k 5 15 "$bin" run -c "$tmp/cdc.toml" >"$tmp/run" 2>&1 || status=$?
if [[ $status != 1 ]] || ! grep -q require_primary "$tmp/run"; then
  echo "standby was not rejected by require_primary"
  exit 1
fi
if (( ${tag%%-*} < 19 )); then
  # The upstream is logical but pg_basebackup did not copy the command-line setting.
  probe postgres_standby_wal_incompatible
  docker exec -u postgres "$pg" pg_ctl -D /tmp/replica -l /tmp/standby.log -o '-c wal_level=logical' -w restart
fi
sql 5433 "ALTER SYSTEM SET sync_replication_slots='on'"
sql 5433 'SELECT pg_reload_conf()' >/dev/null
wait_sql 5433 "SELECT synced AND NOT temporary FROM pg_replication_slots WHERE slot_name='sentinel_logical'"
wal=postgres_standby_wal_unknown
if (( ${tag%%-*} >= 19 )); then wal=postgres_standby_wal_compatible; fi
probe postgres_slot_synced_standby postgres_failover_standby_synced "$wal"
status=0
"$bin" doctor pipeline -c "$tmp/cdc.toml" >"$tmp/text" 2>&1 || status=$?
[[ $status == 1 ]]
grep -q postgres_failover_standby_synced "$tmp/text"
if grep -q sentinel "$tmp/text"; then exit 1; fi
# Only the disposable fixture promotes, with no application writes on either side.
docker exec -u postgres "$pg" pg_ctl -D /tmp/replica -w promote
wait_sql 5433 'SELECT NOT pg_is_in_recovery()'
probe postgres_slot_compatible postgres_wal_compatible postgres_failover_unlisted
wait_sql 5432 "SELECT NOT active FROM pg_replication_slots WHERE slot_name='sentinel_physical'"
configure 5432
probe postgres_failover_physical_unready
