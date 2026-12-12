#!/bin/sh
# Runs the replica-set tests of the repository in a Go container on the replica set's network.
#   tools/replicaset/up.sh && tools/replicaset/test.sh [go test arguments]
set -eu
NET=${RS_NET:-atlasproxy-rs}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
GOIMAGE=${GO_IMAGE:-golang:1.26}
[ $# -gt 0 ] || set -- ./... -run Replica -count=1 -v
docker run --rm --network "$NET" -v "$ROOT":/src -w /src \
  -v atlasproxy-gomod:/go/pkg/mod -v atlasproxy-gocache:/root/.cache/go-build \
  -e MONGO_RS_URI='mongodb://rs1:27017,rs2:27017,rs3:27017/?replicaSet=rs0&heartbeatFrequencyMS=500' \
  -e MONGO_RS_ADMIN='rs1:27017,rs2:27017,rs3:27017' \
  "$GOIMAGE" go test "$@"
