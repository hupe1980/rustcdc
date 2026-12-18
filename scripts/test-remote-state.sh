#!/usr/bin/env bash
# Isolated stores and a throwaway CA. No credentials or mounts from the developer's database.
set -euo pipefail
tmp=$(mktemp -d)
pg=rustcdc-pg-$$
cache=rustcdc-redis-$$
cleanup() {
  docker rm -f "$pg" "$cache" >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT
openssl req -x509 -nodes -newkey rsa:2048 -subj /CN=test-ca -days 1 -keyout "$tmp/ca.key" -out "$tmp/ca.crt" 2>/dev/null
openssl req -nodes -newkey rsa:2048 -subj /CN=localhost -keyout "$tmp/server.key" -out "$tmp/server.csr" 2>/dev/null
echo 'subjectAltName=DNS:localhost' > "$tmp/ext"
openssl x509 -req -in "$tmp/server.csr" -CA "$tmp/ca.crt" -CAkey "$tmp/ca.key" -CAcreateserial -days 1 -extfile "$tmp/ext" -out "$tmp/server.crt"
tag=$(awk '$1=="postgres" {print $2}' crates/rustcdc/tests/support/matrix.txt)
docker run -d --name "$pg" -p 127.0.0.1::5432 -e POSTGRES_PASSWORD=fixture -v "$tmp:/certs:ro" --entrypoint sh "postgres:$tag" -ec '
cp /certs/server.* /tmp/
chown postgres /tmp/server.key
chmod 600 /tmp/server.key
exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/tmp/server.crt -c ssl_key_file=/tmp/server.key -c wal_level=logical'
docker run -d --name "$cache" -p 127.0.0.1::6379 redis:7-alpine redis-server --appendonly yes --appendfsync always --maxmemory-policy noeviction
for _ in {1..60}; do
  if docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
  sleep 1
done
pgport=$(docker port "$pg" 5432/tcp | cut -d: -f2)
port=$(docker port "$cache" 6379/tcp | cut -d: -f2)
export TEST_STATE_PG="postgres://postgres:fixture@localhost:$pgport/postgres?sslrootcert=$tmp/ca.crt"
export TEST_STATE_REDIS="redis://127.0.0.1:$port"
cargo test --locked -p rustcdc-server --all-features --lib state::offset::remote::tests -- --ignored --test-threads=1
RUSTCDC_INTEGRATION=1 cargo test --locked -p rustcdc-server --all-features --test integration_postgres remote_checkpoint_fences_a_second_server -- --ignored --test-threads=1
