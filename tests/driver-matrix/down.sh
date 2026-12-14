#!/bin/sh
# Removes what up.sh started.
for c in dm-proxy-plain dm-proxy-auth dm-proxy-tls dm-proxy-mtls dm-rs1 dm-rs2 dm-rs3 dm-cfg dm-shard dm-mongos; do docker rm -f "$c" >/dev/null 2>&1 || true; done
docker network rm atlasproxy-dm >/dev/null 2>&1 || true
