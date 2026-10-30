#!/usr/bin/env bash
# Isolated MongoDB 8.0 fixtures. Requires Docker and no host MongoDB tools.
set -euo pipefail

prefix=mdbmv-ticket02
image=mongo:8.0
containers=("$prefix-rs" "$prefix-config" "$prefix-shard" "$prefix-lagshard" "$prefix-mongos" "$prefix-standalone" "$prefix-old" "$prefix-directshard" "$prefix-auth")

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
  --shardsvr --replSet shard --port 27017 --bind_ip_all --setParameter enableTestCommands=1 --setParameter periodicNoopIntervalSecs=1
init_rs "$prefix-shard" '{_id:"shard",members:[{_id:0,host:"mdbmv-ticket02-shard:27017"}]}'
start_container "$prefix-mongos" --network "$prefix" -p 127.0.0.1:27181:27017 "$image" \
  mongos --configdb cfg/mdbmv-ticket02-config:27017 --port 27017 --bind_ip_all --setParameter enableTestCommands=1
docker exec "$prefix-mongos" mongosh --quiet --eval \
  'const r=db.adminCommand({addShard:"shard/mdbmv-ticket02-shard:27017"}); if (!r.ok) throw Error(EJSON.stringify(r))' >/dev/null

# A second shard supports the physical pause/causal-bound integration scenario.
start_container "$prefix-lagshard" --network "$prefix" "$image" \
  --shardsvr --replSet lag --port 27017 --bind_ip_all --setParameter enableTestCommands=1 --setParameter periodicNoopIntervalSecs=1
init_rs "$prefix-lagshard" '{_id:"lag",members:[{_id:0,host:"mdbmv-ticket02-lagshard:27017"}]}'
docker exec "$prefix-mongos" mongosh --quiet --eval \
  'const r=db.adminCommand({addShard:"lag/mdbmv-ticket02-lagshard:27017"}); if (!r.ok) throw Error(EJSON.stringify(r))' >/dev/null

start_container "$prefix-standalone" -p 127.0.0.1:27182:27017 "$image" --bind_ip_all
start_container "$prefix-old" -p 127.0.0.1:27183:27017 mongo:7 --replSet old --bind_ip_all
init_rs "$prefix-old" '{_id:"old",members:[{_id:0,host:"localhost:27017"}]}'
start_container "$prefix-directshard" -p 127.0.0.1:27184:27017 "$image" \
  --shardsvr --replSet directshard --port 27017 --bind_ip_all
init_rs "$prefix-directshard" '{_id:"directshard",members:[{_id:0,host:"localhost:27017"}]}'

# Credentials are public, test-only values for the loopback fixture.
start_container "$prefix-auth" -p 127.0.0.1:27185:27017 \
  -e MONGO_INITDB_ROOT_USERNAME=root -e MONGO_INITDB_ROOT_PASSWORD=fixture \
  --entrypoint bash "$image" -c \
  'printf mdbmvLocalFixtureKey123456789 >/tmp/mdbmv-key; chmod 600 /tmp/mdbmv-key; chown mongodb:mongodb /tmp/mdbmv-key; exec /usr/local/bin/docker-entrypoint.sh mongod --replSet auth --bind_ip_all --keyFile /tmp/mdbmv-key'
for ((attempt=0; attempt<60; attempt++)); do
  if docker exec "$prefix-auth" mongosh --quiet -u root -p fixture --authenticationDatabase admin --eval \
    'try { rs.status() } catch(e) { if (e.code!==94) throw e; rs.initiate({_id:"auth",members:[{_id:0,host:"localhost:27017"}]}) }; for(let i=0;i<120 && !db.hello().isWritablePrimary;i++) sleep(500); if(!db.hello().isWritablePrimary) throw Error("primary election timed out")' >/dev/null 2>&1; then
    break
  fi
  if ((attempt==59)); then echo 'Authenticated replica set did not start' >&2; exit 1; fi
  sleep 1
done

cat <<'EOF'
Replica set: mongodb://127.0.0.1:27180/?directConnection=true
Mongos:      mongodb://127.0.0.1:27181/
Negative:    mongodb://127.0.0.1:27182/,mongodb://127.0.0.1:27183/?directConnection=true,mongodb://127.0.0.1:27184/?directConnection=true
Auth:        mongodb://root:fixture@127.0.0.1:27185/?directConnection=true&authSource=admin
Stop and delete only these fixtures: scripts/mongodb-test-env.sh stop
EOF
