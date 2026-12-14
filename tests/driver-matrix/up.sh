#!/bin/sh
# Starts what the driver matrix runs against, all in Docker on the network "atlasproxy-dm":
#   dm-rs1, dm-rs2, dm-rs3   (rs1 is also published on 127.0.0.1:27020, for the control runs that skip the proxy) a three-node replica set rs0 of one MongoDB server version (rs1 priority 2; mirrored reads off;
#                            test commands on, for the failpoints of the retry checks)
#   dm-proxy-plain  :27016   the proxy with no authentication (the default way to run it)
#   dm-proxy-auth   :27017   -auth-users (SCRAM-SHA-256; user app-0007, password pw-app-0007)
#   dm-proxy-tls    :27018   -tls-cert/-tls-key (server TLS only)
#   dm-proxy-mtls   :27019   TLS with client certificates (-tls-client-ca -auth-mtls; certificate CN app-0007)
# All four proxies point at the replica set. Their ports are published on 127.0.0.1; the admin listener of the plain one on :9100.
#
#   tests/driver-matrix/up.sh [server version, e.g. 7.0]      # default 8.0
#   PROXY_BIN=/path/to/linux-binary tests/driver-matrix/up.sh # default bin/mongodb-atlas-proxy-linux (make it with GOOS=linux go build)
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
VER=${1:-8.0}
NET=atlasproxy-dm
W=$HERE/.work
PROXY_BIN=${PROXY_BIN:-$ROOT/bin/mongodb-atlas-proxy-linux}
HOSTBIN=${HOSTBIN:-$ROOT/bin/mongodb-atlas-proxy}
[ -x "$PROXY_BIN" ] || { echo "no Linux proxy binary at $PROXY_BIN (GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -o bin/mongodb-atlas-proxy-linux ./proxy/cmd/mongodb-atlas-proxy)" >&2; exit 1; }

"$HERE/down.sh" >/dev/null 2>&1 || true
mkdir -p "$W"
docker network create "$NET" >/dev/null

# certificates and the users file (once)
if [ ! -f "$W/certs/ca.pem" ]; then "$HERE/certs.sh" "$W/certs"; fi
rm -f "$W/users.json"
[ -x "$HOSTBIN" ] || { echo "no host proxy binary at $HOSTBIN (go build -o bin/mongodb-atlas-proxy ./proxy/cmd/mongodb-atlas-proxy)" >&2; exit 1; }
printf '%s' 'pw-app-0007' | "$HOSTBIN" hash-password -user app-0007 -file "$W/users.json" >/dev/null

for i in 1 2 3; do
  pub=""; [ "$i" = 1 ] && pub="-p 127.0.0.1:27020:27017"
  # shellcheck disable=SC2086
  docker run -d --name "dm-rs$i" --network "$NET" $pub "mongo:$VER" mongod --replSet rs0 --bind_ip_all \
    --wiredTigerCacheSizeGB 0.5 --setParameter enableTestCommands=1 --setParameter "mirrorReads={samplingRate: 0.0}" >/dev/null
done
SH=$(docker exec dm-rs1 sh -c 'command -v mongosh || command -v mongo')
for i in 1 2 3; do
  n=0
  until docker exec "dm-rs$i" "$SH" --quiet --eval 'db.adminCommand({ping:1}).ok' >/dev/null 2>&1; do
    n=$((n + 1)); [ "$n" -lt 90 ] || { echo "dm-rs$i does not start" >&2; docker logs --tail 20 "dm-rs$i" >&2; exit 1; }
    sleep 1
  done
done
docker exec dm-rs1 "$SH" --quiet --eval '
rs.initiate({_id: "rs0", members: [
  {_id: 0, host: "dm-rs1:27017", priority: 2},
  {_id: 1, host: "dm-rs2:27017", priority: 1},
  {_id: 2, host: "dm-rs3:27017", priority: 1}]})' >/dev/null
n=0
until docker exec dm-rs1 "$SH" --quiet --eval '
  const s = rs.status(); const ok = s.members.length == 3 && s.members.filter(m => m.stateStr == "PRIMARY").length == 1 && s.members.filter(m => m.stateStr == "SECONDARY").length == 2;
  quit(ok ? 0 : 1)' >/dev/null 2>&1; do
  n=$((n + 1)); [ "$n" -lt 120 ] || { echo "the replica set does not settle" >&2; exit 1; }
  sleep 1
done

UP='mongodb://dm-rs1:27017,dm-rs2:27017,dm-rs3:27017/?replicaSet=rs0&appName=proxy-dm'
common='-statsd off -telemetry -loglevel info'
start() { # name port admin-port-or-0 extra-args...
  name=$1; port=$2; admin=$3; shift 3
  ap=""; [ "$admin" = 0 ] || ap="-p 127.0.0.1:$admin:9100"
  # shellcheck disable=SC2086
  docker run -d --name "dm-proxy-$name" --network "$NET" -p "127.0.0.1:$port:$port" $ap \
    -v "$PROXY_BIN":/proxy:ro -v "$W":/w:ro alpine:latest /proxy $common -admin 0.0.0.0:9100 "$@" ":$port=$UP" >/dev/null
}
start plain 27016 9100
start auth 27017 0 -auth-users /w/users.json
start tls 27018 0 -tls-cert /w/certs/server.pem -tls-key /w/certs/server-key.pem
start mtls 27019 0 -tls-cert /w/certs/server.pem -tls-key /w/certs/server-key.pem -tls-client-ca /w/certs/ca.pem -auth-mtls

# wait until each proxy has found the replica set and answers as a mongos
for port in 27016; do
  n=0
  until [ "$(mongosh --quiet "mongodb://127.0.0.1:$port/?directConnection=true" --eval 'db.getSiblingDB("admin").runCommand({hello:1}).msg' 2>/dev/null | tail -1)" = "isdbgrid" ] && \
        [ "$(mongosh --quiet "mongodb://127.0.0.1:$port/?directConnection=true" --eval 'db.getSiblingDB("admin").runCommand({buildInfo:1}).ok' 2>/dev/null | tail -1)" = "1" ]; do
    n=$((n + 1)); [ "$n" -lt 60 ] || { echo "proxy on $port does not answer" >&2; docker logs --tail 20 dm-proxy-plain >&2; exit 1; }
    sleep 1
  done
done
sleep 3
V=$(docker exec dm-rs1 "$SH" --quiet --eval 'db.version()' | tail -1)
echo "server $V (mongo:$VER): rs0 on the Docker network $NET; proxies on 127.0.0.1: plain 27016, auth 27017, tls 27018, mtls 27019; admin 9100"
echo "$V" > "$W/server-version"
