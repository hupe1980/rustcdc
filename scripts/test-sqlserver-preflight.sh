#!/usr/bin/env bash
# The fixture alone provisions CDC. The CLI must never create its truncate objects.
set -euo pipefail
bin=${RUSTCDC_BIN:-target/debug/rustcdc}
# The server reads every exported RUSTCDC_ variable as a setting.
export -n RUSTCDC_BIN
tag=$(awk '$1=="sqlserver" {print $2}' crates/rustcdc/tests/support/matrix.txt)
tmp=$(mktemp -d)
db=""
reader=""
cleanup() {
  if [[ -n "$reader" ]]; then kill "$reader" 2>/dev/null || true; wait "$reader" || true; fi
  if [[ -n "$db" ]]; then docker rm -f "$db" >/dev/null || true; fi
  rm -rf "$tmp"
}
trap cleanup EXIT
export SQLCMDPASSWORD='Sentinel_Str0ng!Pass'
db=$(docker run --rm -d -p 127.0.0.1::1433 -e ACCEPT_EULA=Y -e MSSQL_PID=Developer \
  -e MSSQL_SA_PASSWORD="$SQLCMDPASSWORD" "mcr.microsoft.com/mssql/server:$tag")
port=$(docker port "$db" 1433/tcp | cut -d: -f2)
sql() {
  docker exec -e SQLCMDPASSWORD "$db" /opt/mssql-tools18/bin/sqlcmd -S localhost -C -U sa -b -l 4 -d "${2:-sentinel_db}" -Q "$1"
}
for _ in {1..120}; do
  if sql 'SELECT 1' master &>/dev/null; then break; fi
  sleep 1
done
sql 'CREATE DATABASE sentinel_db' master
configure() {
  cat >"$tmp/cdc.toml" <<TOML
api_version="v1"
[source.sqlserver]
host="127.0.0.1"
port=$port
user="${2:-sa}"
password={env="SQLCMDPASSWORD"}
database="sentinel_db"
table_include_list=[$1]
[source.sqlserver.transport]
mode="${3:-plaintext}"
[sink]
type="stdout"
[state]
dir="$tmp/state"
TOML
}
probe() {
  local status=0
  "$bin" doctor pipeline -c "$tmp/cdc.toml" --json >"$tmp/report" 2>"$tmp/errors" || status=$?
  [[ $status == 1 && ! -s "$tmp/errors" && ! -e "$tmp/state" ]]
  if grep -qi sentinel "$tmp/report"; then echo 'identifier leaked' >&2; exit 1; fi
  for code in "$@"; do
    jq -e --arg code "$code" 'any(.[]; .code == $code)' "$tmp/report" >/dev/null || {
      echo "missing $code" >&2
      jq -r '.[].code' "$tmp/report" >&2
      exit 1
    }
    echo "$code"
  done
}
configure ''
probe sqlserver_cdc_disabled sqlserver_version_supported sqlserver_writable
sql 'EXEC sys.sp_cdc_enable_db'
probe sqlserver_cdc_enabled sqlserver_instances_empty
sql "CREATE LOGIN sentinel_reader WITH PASSWORD='$SQLCMDPASSWORD'; CREATE USER sentinel_reader FOR LOGIN sentinel_reader;
CREATE TABLE dbo.sentinel_orders (id int PRIMARY KEY);
EXEC sys.sp_cdc_enable_table @source_schema=N'dbo',@source_name=N'sentinel_orders',@role_name=NULL,@supports_net_changes=0;
INSERT INTO dbo.sentinel_orders VALUES(1); EXEC sys.sp_cdc_scan"
configure '' sentinel_reader
probe sqlserver_catalog_denied sqlserver_cdc_enabled
sql "ALTER ROLE db_ddladmin ADD MEMBER sentinel_reader;
GRANT SELECT ON cdc.change_tables TO sentinel_reader;
GRANT SELECT ON dbo.sentinel_orders TO sentinel_reader;
DENY SELECT ON cdc.captured_columns TO sentinel_reader"
probe sqlserver_metadata_denied
# Ordinary readers only need catalog and selected-table access. A real row must
# reach the sink without granting setup rights or a schema-wide SELECT.
sql "ALTER ROLE db_ddladmin DROP MEMBER sentinel_reader;
GRANT SELECT ON cdc.captured_columns TO sentinel_reader;
GRANT SELECT ON cdc.index_columns TO sentinel_reader"
configure '"dbo.sentinel_orders"' sentinel_reader
probe sqlserver_metadata_ready sqlserver_tables_covered sqlserver_rows_denied
sql "GRANT SELECT ON cdc.dbo_sentinel_orders_CT TO sentinel_reader"
probe sqlserver_metadata_ready sqlserver_tables_covered sqlserver_floor_ready sqlserver_rows_readable
sed '/^\[sink\]/,$d' "$tmp/cdc.toml" >"$tmp/run.toml"
cat >>"$tmp/run.toml" <<TOML
[sink]
type="file_jsonl"
path="$tmp/events.jsonl"
[state]
dir="$tmp/reader-state"
[admin]
enabled=false
[runtime]
TOML
"$bin" run -c "$tmp/run.toml" >"$tmp/run" 2>&1 &
reader=$!
for _ in {1..30}; do
  if [[ -s "$tmp/events.jsonl" ]] || ! kill -0 "$reader" 2>/dev/null; then break; fi
  sleep 1
done
if [[ ! -s "$tmp/events.jsonl" ]]; then
  echo 'restricted reader failed to deliver a row' >&2
  cat "$tmp/run" >&2
  exit 1
fi
kill "$reader"
wait "$reader"
reader=""
jq -se 'any(.[]; .table=="sentinel_orders" and (.after.id|tostring)=="1")' "$tmp/events.jsonl" >/dev/null
# A hidden source table must not turn a partial selection into a pass.
sql "REVOKE SELECT ON dbo.sentinel_orders FROM sentinel_reader"
probe sqlserver_catalog_unknown
sql "GRANT SELECT ON dbo.sentinel_orders TO sentinel_reader"
configure '"dbo.missing"'
probe sqlserver_include_unmatched
configure '"dbo.*","sentinel_orders","dbo.missing"'
probe sqlserver_include_unmatched sqlserver_floor_ready
configure '"dbo.*","sentinel_orders"'
probe sqlserver_tables_covered sqlserver_floor_ready sqlserver_metadata_ready
# Two generations during an instance migration must predict one row topic.
sql "EXEC sys.sp_cdc_enable_table @source_schema=N'dbo',@source_name=N'sentinel_orders',@capture_instance=N'sentinel_next',@role_name=NULL,@supports_net_changes=0"
# The topic placeholder belongs to rustcdc.
# shellcheck disable=SC2016
sed 's/type="stdout"/type="kafka"\
brokers="127.0.0.1:1"\
topic="sentinel.${table}"/' "$tmp/cdc.toml" >"$tmp/kafka"
mv "$tmp/kafka" "$tmp/cdc.toml"
probe sqlserver_tables_covered kafka_topic_unknown
jq -e 'any(.[]; .topics.expected == 1)' "$tmp/report" >/dev/null
sed 's/"sentinel_orders"/"dbo.missing"/' "$tmp/cdc.toml" >"$tmp/partial"
mv "$tmp/partial" "$tmp/cdc.toml"
probe sqlserver_include_unmatched kafka_selection_unknown
sql "IF OBJECT_ID('cdc.rustcdc_truncate_events') IS NOT NULL OR EXISTS (SELECT 1 FROM sys.triggers WHERE name='rustcdc_truncate_capture') THROW 50000, 'probe wrote setup objects', 1"
configure '' sa tls
probe sqlserver_cdc_unknown sqlserver_catalog_unknown
