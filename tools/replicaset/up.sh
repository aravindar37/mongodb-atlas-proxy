#!/bin/sh
# Starts a three-node MongoDB replica set in Docker, as the tests of secondary reads need it:
#   rs1  priority 2 (the usual primary)
#   rs2  priority 1
#   rs3  priority 0, tagged {nodeType: "ANALYTICS"} (like an Atlas analytics node: it never becomes primary)
# Mirrored reads (the primary copies a sample of its reads to the secondaries) are off, so that a count of the reads on a
# secondary is a count of what a client sent there.
# The nodes are on the Docker network "atlasproxy-rs" and reach each other by name, so the tests run in a container
# on that network (tools/replicaset/test.sh); from the host the names do not resolve.
set -eu
IMAGE=${MONGO_IMAGE:-mongo:8.0}
NET=${RS_NET:-atlasproxy-rs}
docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null
for i in 1 2 3; do
  docker rm -f "rs$i" >/dev/null 2>&1 || true
  docker run -d --name "rs$i" --network "$NET" "$IMAGE" mongod --replSet rs0 --bind_ip_all --setParameter "mirrorReads={samplingRate: 0.0}" >/dev/null
done
for i in 1 2 3; do
  n=0
  until docker exec "rs$i" mongosh --quiet --eval 'db.hello().ok' >/dev/null 2>&1; do
    n=$((n + 1)); [ "$n" -lt 60 ] || { echo "rs$i does not start" >&2; exit 1; }
    sleep 1
  done
done
docker exec rs1 mongosh --quiet --eval '
rs.initiate({_id: "rs0", members: [
  {_id: 0, host: "rs1:27017", priority: 2},
  {_id: 1, host: "rs2:27017", priority: 1},
  {_id: 2, host: "rs3:27017", priority: 0, tags: {nodeType: "ANALYTICS"}}]})' >/dev/null
n=0
until docker exec rs1 mongosh --quiet --eval '
  const s = rs.status(); const ok = s.members.length == 3 && s.members.filter(m => m.stateStr == "PRIMARY").length == 1 && s.members.filter(m => m.stateStr == "SECONDARY").length == 2;
  quit(ok ? 0 : 1)' >/dev/null 2>&1; do
  n=$((n + 1)); [ "$n" -lt 90 ] || { echo "the replica set does not settle" >&2; exit 1; }
  sleep 1
done
echo "replica set rs0 is up: mongodb://rs1:27017,rs2:27017,rs3:27017/?replicaSet=rs0 (on the Docker network $NET)"
