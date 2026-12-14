#!/bin/bash
# Runs the compatibility suite against Atlas: directly, and through a running proxy that fronts the same cluster.
#
#   ATLAS_URI='mongodb+srv://user:password@cluster.example.mongodb.net/' ./run_atlas.sh [PROXY_URI] [suite options]
#
# PROXY_URI defaults to mongodb://127.0.0.1:27016/. The Atlas URI is read from the environment of this process only, never
# from a command line, and its query string (options such as a label) is dropped for the direct side.
set -euo pipefail
: "${ATLAS_URI:?set ATLAS_URI to the connection string of the cluster}"
PROXY_URI="${1:-mongodb://127.0.0.1:27016/}"
[ $# -gt 0 ] && shift
export COMPAT_DIRECT_URI="${ATLAS_URI%%\?*}"
cd "$(dirname "$0")"
exec go run . -proxy "$PROXY_URI" -report results/atlas-8.0.40.json "$@"
