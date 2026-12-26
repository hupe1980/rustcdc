#!/usr/bin/env bash
# Only fixture SQL may change server configuration or grants.
set -euo pipefail
bin=${RUSTCDC_BIN:-target/debug/rustcdc}
# The server reads every exported RUSTCDC_ variable as a setting.
export -n RUSTCDC_BIN
doctor_bin=$(realpath "$bin")
tmp=$(mktemp -d)
container=""
cleanup() {
  if [[ -n "$container" ]]; then docker rm -f "$container" >/dev/null || true; fi
  rm -rf "$tmp"
}
trap cleanup EXIT
export BINLOG_DOCTOR_PASSWORD=sentinel_password
sql() {
  docker exec "$container" "$client" -uroot -pfixture -Nse "$1" 2>/dev/null
}
probe() {
  local status=0
  "$bin" doctor pipeline -c "$tmp/cdc.toml" --json >"$tmp/report" 2>"$tmp/errors" || status=$?
  # stdout does not offer a destination probe.
  [[ $status == 1 && ! -s "$tmp/errors" ]]
  if grep -q sentinel "$tmp/report"; then echo 'identifier leaked' >&2; return 1; fi
  for code in "$@"; do
    jq -e --arg code "$code" 'any(.[]; .code == $code)' "$tmp/report" >/dev/null || {
      echo "missing $code" >&2
      jq -r '.[].code' "$tmp/report" >&2
      exit 1
    }
  done
  [[ ! -e "$tmp/state-$engine" ]]
}
reject() {
  local status=0
  timeout -k 5 15 "$bin" run -c "$tmp/cdc.toml" >"$tmp/run" 2>&1 || status=$?
  if [[ $status != 1 ]] || ! grep -q "$1" "$tmp/run"; then
    echo "expected startup rejection for $1 (status $status)" >&2
    exit 1
  fi
}
for engine in ${ENGINES:-mysql mariadb}; do
  tag=$(awk -v db="$engine" '$1==db {print $2}' crates/rustcdc/tests/support/matrix.txt)
  client=$engine
  echo "Testing $engine:$tag"
  container=$(docker run -d --rm -p 127.0.0.1::3306 -e MYSQL_ROOT_PASSWORD=fixture "$engine:$tag" \
    --server-id=1 --log-bin=binlog --binlog-format=ROW --binlog-row-metadata=FULL --binlog-row-image=FULL)
  for _ in {1..90}; do
    if docker exec "$container" "$client" -h127.0.0.1 -uroot -pfixture -e 'SELECT 1' &>/dev/null; then break; fi
    sleep 1
  done
  sql "CREATE DATABASE sentinel_db; CREATE USER 'sentinel_cdc'@'%' IDENTIFIED BY '$BINLOG_DOCTOR_PASSWORD';
    GRANT ALL PRIVILEGES ON sentinel_db.* TO 'sentinel_cdc'@'%';
    GRANT REPLICATION CLIENT ON *.* TO 'sentinel_cdc'@'%'"
  cat >"$tmp/cdc.toml" <<CONFIG
api_version = "v1"
[source.$engine]
host = "127.0.0.1"
port = $(docker port "$container" 3306/tcp | cut -d: -f2)
user = "sentinel_cdc"
password = { env = "BINLOG_DOCTOR_PASSWORD" }
database = "sentinel_db"
server_id = 123
[source.$engine.transport]
mode = "plaintext"
[sink]
type = "stdout"
[state]
dir = "$tmp/state-$engine"
[admin]
enabled = false
CONFIG
  probe binlog_replication_unknown binlog_position_ready binlog_image_full
  sql "REVOKE REPLICATION CLIENT ON *.* FROM 'sentinel_cdc'@'%'"
  probe binlog_replication_unknown binlog_position_unknown binlog_image_full
  sql "GRANT REPLICATION CLIENT ON *.* TO 'sentinel_cdc'@'%'"
  sql "GRANT REPLICATION SLAVE ON *.* TO 'sentinel_cdc'@'%'"
  sql "SET GLOBAL log_output='TABLE'; SET GLOBAL general_log=ON"
  probe binlog_replication_ready binlog_enabled binlog_format_row binlog_metadata_full binlog_writable
  sql "SET GLOBAL general_log=OFF"
  counts=$(sql "SELECT COUNT(DISTINCT thread_id), COUNT(*) FROM mysql.general_log
    WHERE user_host LIKE 'sentinel_cdc%' AND command_type='Query'
      AND (argument LIKE 'SHOW %' OR argument LIKE '%information_schema.USER_PRIVILEGES%')")
  [[ "$counts" == $'1\t3' ]] || { echo "unexpected session and query counts $counts"; exit 1; }
  sql "CREATE DATABASE sentinel_other;
    GRANT SELECT ON sentinel_other.* TO 'sentinel_cdc'@'%';
    CREATE TABLE sentinel_other.orders (id INT);
    CREATE TABLE sentinel_db.orders (id INT);
    CREATE VIEW sentinel_db.orders_view AS SELECT id FROM sentinel_db.orders"
  mv "$tmp/cdc.toml" "$tmp/literal"
  # shellcheck disable=SC2016
  sed '/^server_id/a\
table_include_list = ["sentinel_db.orders*", "orders"]
s/type = "stdout"/type = "kafka"\
brokers = "127.0.0.1:1"\
topic = "sentinel.${schema}.${table}"/' "$tmp/literal" >"$tmp/cdc.toml"
  sql "SET GLOBAL general_log=ON"
  probe binlog_tables_visible kafka_topic_unknown
  sql "SET GLOBAL general_log=OFF"
  jq -e 'any(.[]; .topics.expected == 2 and .topics.write == "unknown")' "$tmp/report" >/dev/null
  counts=$(sql "SELECT COUNT(DISTINCT thread_id), COUNT(*) FROM mysql.general_log
    WHERE user_host LIKE 'sentinel_cdc%' AND command_type='Query'
      AND (argument LIKE 'SHOW %' OR argument LIKE '%information_schema.USER_PRIVILEGES%'
        OR argument LIKE '%information_schema.TABLES%')")
  # Both diagnoses combined. Three prerequisites each, plus one catalog query.
  [[ "$counts" == $'2\t7' ]] || { echo "unexpected routing query counts $counts"; exit 1; }
  writes=$(sql "SELECT COUNT(*) FROM mysql.general_log WHERE user_host LIKE 'sentinel_cdc%'
    AND (command_type LIKE 'Binlog%' OR command_type LIKE 'Register%'
      OR argument REGEXP '^(INSERT|DELETE|UPDATE|REPLACE|CREATE|DROP|ALTER|SET GLOBAL|FLUSH) ')")
  [[ "$writes" == 0 ]] || { echo "unexpected write or replication command"; exit 1; }
  "$bin" doctor pipeline -c "$tmp/cdc.toml" >"$tmp/text" 2>"$tmp/errors" && exit 1
  [[ $? == 1 && ! -s "$tmp/errors" ]]
  grep -q 'binlog_tables_visible' "$tmp/text"
  grep -q '2 expected, unknown missing, 0 render errors, topic WRITE unknown' "$tmp/text"
  if grep -q sentinel "$tmp/text"; then echo 'identifier leaked' >&2; exit 1; fi
  sed 's/"orders"/"missing"/' "$tmp/cdc.toml" >"$tmp/partial"
  mv "$tmp/partial" "$tmp/cdc.toml"
  probe binlog_include_unmatched kafka_selection_unknown
  sed 's/plaintext/tls/' "$tmp/cdc.toml" >"$tmp/tls"
  mv "$tmp/tls" "$tmp/cdc.toml"
  probe binlog_tables_unknown kafka_selection_unknown
  mv "$tmp/literal" "$tmp/cdc.toml"
  # A healthy source and a new file target should pass without creating output.
  mv "$tmp/cdc.toml" "$tmp/original"
  sed 's/type = "stdout"/type = "file_jsonl"\
path = "sentinel-new\/events.jsonl"/' "$tmp/original" >"$tmp/cdc.toml"
  cat >>"$tmp/cdc.toml" <<'ROUTE'
[[sinks]]
name = "orders"
type = "file_jsonl"
path = "sentinel-new/orders.jsonl"
[[pipeline.routes]]
table_pattern = "sentinel_db.orders"
sink = "orders"
ROUTE
  (cd "$tmp" && "$doctor_bin" doctor pipeline -c cdc.toml --json >file-report)
  jq -e 'all(.[]; .status == "pass") and
    any(.[]; .code == "route_matched" and .route_index == 0) and
    ([.[] | select(.code == "file_jsonl_missing")] | length == 2)' "$tmp/file-report" >/dev/null
  [[ ! -e "$tmp/sentinel-new" && ! -e "$tmp/state-$engine" ]]
  mv "$tmp/original" "$tmp/cdc.toml"
  if [[ $engine == mysql ]]; then
    sql "SET GLOBAL binlog_row_value_options='PARTIAL_JSON'; SET GLOBAL binlog_row_metadata='MINIMAL'"
    probe binlog_metadata_partial binlog_json_partial
    sql "SET GLOBAL binlog_row_value_options=''; SET GLOBAL binlog_row_metadata='FULL'"
  else
    sql "SET GLOBAL binlog_row_metadata='NO_LOG'"
    probe binlog_metadata_partial
    sql "SET GLOBAL binlog_row_metadata='FULL'"
  fi
  sql "SET GLOBAL read_only=ON"
  probe binlog_primary_required
  sql "SET GLOBAL read_only=OFF"
  sed 's/plaintext/tls/' "$tmp/cdc.toml" >"$tmp/tls"
  mv "$tmp/cdc.toml" "$tmp/plain"
  mv "$tmp/tls" "$tmp/cdc.toml"
  probe binlog_logging_unknown
  mv "$tmp/plain" "$tmp/cdc.toml"
  sql "SET GLOBAL binlog_row_image='MINIMAL'"
  probe binlog_image_partial binlog_replication_ready
  [[ $(sql 'SELECT @@GLOBAL.binlog_row_image') == MINIMAL ]]
  reject binlog_row_image
  sql "SET GLOBAL binlog_row_image='FULL'; SET GLOBAL read_only=ON"
  reject require_primary
  # Opting into a read-only endpoint must still enforce the replication grant.
  sed 's/^api_version = "v1"/api_version = "v1"\
[source]\
require_primary = false/' "$tmp/cdc.toml" >"$tmp/replica"
  mv "$tmp/replica" "$tmp/cdc.toml"
  sql "REVOKE REPLICATION SLAVE ON *.* FROM 'sentinel_cdc'@'%'"
  reject 'REPLICATION SLAVE'
  docker rm -f "$container" >/dev/null
  container=""
done
