#!/bin/sh
# Runs a representative set of driver versions (the oldest and the newest of each language) against other MongoDB server versions:
#   tools/driver-matrix/run-servers.sh 7.0 6.0 5.0 4.4
# For every server version: up.sh, run.py on the set below, down.sh. The results go to results/server-<version>.json.
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
SET=${DM_SET:-4.20.3,3.12.3,7.10.0,6.8.0,3.6.12,5.17.0,4.4.2,3.12.14,v1.17.10,v2.11.0,2.19.3,mongosh-2.9.2,mongo-4.4}
for v in "$@"; do
  echo "=== MongoDB $v"
  "$HERE/up.sh" "$v"
  python3 "$HERE/run.py" --only "$SET"
  "$HERE/down.sh"
done
