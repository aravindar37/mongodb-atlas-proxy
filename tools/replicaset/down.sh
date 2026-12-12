#!/bin/sh
# Removes what up.sh started.
NET=${RS_NET:-atlasproxy-rs}
for i in 1 2 3; do docker rm -f "rs$i" >/dev/null 2>&1 || true; done
docker network rm "$NET" >/dev/null 2>&1 || true
