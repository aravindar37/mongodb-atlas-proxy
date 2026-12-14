#!/bin/bash
# Runs the compatibility suite against Atlas, directly and through the local proxy. The URI stays in this process's
# environment only (never on a command line).
U=$(sudo awk '/^ATLAS_URI=/{sub(/^ATLAS_URI=/,""); print}' /etc/mongobetween/env | tr -d '"')
export COMPAT_DIRECT_URI="${U%%\?*}"
exec /tmp/proxy-compat -proxy mongodb://127.0.0.1:27016/ -report /tmp/compat-atlas.json "$@"
