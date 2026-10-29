#!/usr/bin/env bash
# Isolated MongoDB 8.0 fixtures. Requires Docker and no host MongoDB tools.
set -euo pipefail

prefix=mdbmv-ticket02
image=mongo:8.0
containers=("$prefix-rs" "$prefix-config" "$prefix-shard" "$prefix-mongos")

if [[ ${1:-} == stop ]]; then
  for container in "${containers[@]}"; do
    if docker container inspect "$container" >/dev/null 2>&1; then
      docker rm -f "$container" >/dev/null
    fi
  done
  if docker network inspect "$prefix" >/dev/null 2>&1; then
    docker network rm "$prefix" >/dev/null
  fi
  exit
fi
if [[ ${1:-start} != start ]]; then
  echo 'Usage: scripts/mongodb-test-env.sh [start|stop]' >&2
  exit 2
fi

wait_ping() {
  local container=$1
  for ((attempt=0; attempt<60; attempt++)); do
    if docker exec "$container" mongosh --quiet --eval 'quit(db.adminCommand({ping:1}).ok ? 0 : 1)' >/dev/null 2>&1; then
      return
    fi
    sleep 1
  done
  echo "MongoDB failed to start: $container" >&2
  return 1
}

start_container() {
  local container=$1
  shift
  if docker container inspect "$container" >/dev/null 2>&1; then
    docker start "$container" >/dev/null
  else
    docker run -d --name "$container" "$@" >/dev/null
  fi
  wait_ping "$container"
}

init_rs() {
  local container=$1 config=$2
  docker exec "$container" mongosh --quiet --eval \
    "try { rs.status() } catch (e) { if (e.code !== 94) throw e; rs.initiate($config) }; for (let i=0; i<120 && !db.hello().isWritablePrimary; i++) sleep(500); if (!db.hello().isWritablePrimary) throw Error('primary election timed out')" >/dev/null
}

docker network inspect "$prefix" >/dev/null 2>&1 || docker network create "$prefix" >/dev/null
start_container "$prefix-rs" -p 127.0.0.1:27180:27017 "$image" \
  --replSet mdbmv --bind_ip_all --setParameter enableTestCommands=1
init_rs "$prefix-rs" '{_id:"mdbmv",members:[{_id:0,host:"localhost:27017"}]}'
start_container "$prefix-config" --network "$prefix" "$image" \
  --configsvr --replSet cfg --port 27017 --bind_ip_all
init_rs "$prefix-config" '{_id:"cfg",configsvr:true,members:[{_id:0,host:"mdbmv-ticket02-config:27017"}]}'
start_container "$prefix-shard" --network "$prefix" "$image" \
  --shardsvr --replSet shard --port 27017 --bind_ip_all --setParameter enableTestCommands=1
init_rs "$prefix-shard" '{_id:"shard",members:[{_id:0,host:"mdbmv-ticket02-shard:27017"}]}'
start_container "$prefix-mongos" --network "$prefix" -p 127.0.0.1:27181:27017 "$image" \
  mongos --configdb cfg/mdbmv-ticket02-config:27017 --port 27017 --bind_ip_all --setParameter enableTestCommands=1
docker exec "$prefix-mongos" mongosh --quiet --eval \
  'const r=db.adminCommand({addShard:"shard/mdbmv-ticket02-shard:27017"}); if (!r.ok) throw Error(EJSON.stringify(r))' >/dev/null

cat <<'EOF'
Replica set: mongodb://127.0.0.1:27180/?directConnection=true
Mongos:      mongodb://127.0.0.1:27181/
Stop and delete only these fixtures: scripts/mongodb-test-env.sh stop
EOF
