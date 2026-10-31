#!/usr/bin/env bash
# Dedicated three-voter fixture. Shared network namespace makes advertised
# localhost addresses reachable both from macOS tests and between containers.
set -euo pipefail
prefix=mdbmv-deploy09
old_image=${MDBMV_PATCH_FROM_IMAGE:-mongo:8.0.16@sha256:4b58ebcb1dc7a7b4e84cd8ce9098d48764ae4478876898ff9551acf2ac4a6a6d}
new_image=${MDBMV_PATCH_TO_IMAGE:-mongo:8.0@sha256:d0d926f94df099bff534b7ee5b5986458131a22489dfff8664509af0c1e2ca9c}
uri='mongodb://localhost:27200,localhost:27201,localhost:27202/?replicaSet=deploy09'

shell() {
  docker exec "$prefix-net" mongosh "$uri" --quiet --eval "$1"
}

wait_member() {
  local port=$1 state=$2
  for ((attempt=0; attempt<120; attempt++)); do
    if docker exec "$prefix-net" mongosh --quiet --port "$port" --eval \
      "const h=db.hello(); quit(($state) ? 0 : 1)" >/dev/null 2>&1; then
      return
    fi
    sleep 1
  done
  echo "Member $port did not reach requested state" >&2
  return 1
}

start_member() {
  local port=$1 image=$2
  if docker container inspect "$prefix-$port" >/dev/null 2>&1; then
    docker start "$prefix-$port" >/dev/null
  else
    docker run -d --name "$prefix-$port" --network "container:$prefix-net" \
      --mount "type=volume,source=$prefix-$port,target=/data/db" \
      "$image" --replSet deploy09 --port "$port" --bind_ip_all \
      --wiredTigerCacheSizeGB 0.25 --setParameter enableTestCommands=1 >/dev/null
  fi
  wait_member "$port" 'h.ok'
}

stepdown() {
  local before
  before=$(shell 'print(db.hello().primary)')
  shell 'db.adminCommand({replSetStepDown:30, secondaryCatchUpPeriodSecs:15})' >/dev/null
  shell "if (db.hello().primary === '$before') throw Error('primary did not change'); print('primary: $before -> '+db.hello().primary)"
}

case ${1:-} in
  start)
    if ! docker container inspect "$prefix-net" >/dev/null 2>&1; then
      docker run -d --name "$prefix-net" \
        -p 127.0.0.1:27200:27200 -p 127.0.0.1:27201:27201 \
        -p 127.0.0.1:27202:27202 --entrypoint bash "$new_image" \
        -c 'exec sleep infinity' >/dev/null
    else
      docker start "$prefix-net" >/dev/null
    fi
    for port in 27200 27201 27202; do start_member "$port" "$old_image"; done
    docker exec "$prefix-net" mongosh --quiet --port 27200 --eval \
      'try { rs.status() } catch(e) { if(e.code!==94) throw e; rs.initiate({_id:"deploy09",members:[{_id:0,host:"localhost:27200"},{_id:1,host:"localhost:27201"},{_id:2,host:"localhost:27202"}],settings:{electionTimeoutMillis:2000}}) }' >/dev/null
    shell 'if (!db.hello().isWritablePrimary) throw Error("no primary")' >/dev/null
    for port in 27200 27201 27202; do wait_member "$port" 'h.isWritablePrimary || h.secondary'; done
    echo "$uri"
    ;;
  stepdown) stepdown ;;
  upgrade)
    # Validate actual binaries before touching data. Only forward 8.0 patches.
    from=$(shell 'print(db.version())')
    to=$(docker run --rm --entrypoint mongod "$new_image" --version | sed -n 's/^db version v//p')
    shell "const f='$from'.split('.').map(Number), t='$to'.split('.').map(Number); if(f.length!==3 || t.length!==3 || f[0]!==8 || f[1]!==0 || t[0]!==8 || t[1]!==0 || !(t[2]>f[2])) throw Error('expected distinct increasing 8.0 patches: $from -> $to')" >/dev/null
    original=$(shell 'print(db.hello().primary.split(":")[1])')
    for port in 27200 27201 27202 "$original"; do
      if [[ $port == "$original" && ${secondaries_done:-0} != 2 ]]; then continue; fi
      # Roles can change spontaneously during the rolling operation.
      if docker exec "$prefix-net" mongosh --quiet --port "$port" --eval \
        'quit(db.hello().isWritablePrimary ? 0 : 1)' >/dev/null; then stepdown; fi
      wait_member "$port" 'h.secondary'
      docker stop -t 30 "$prefix-$port" >/dev/null
      docker rm "$prefix-$port" >/dev/null
      start_member "$port" "$new_image"
      wait_member "$port" 'h.isWritablePrimary || h.secondary'
      secondaries_done=$((${secondaries_done:-0}+1))
      echo "upgraded localhost:$port: $from -> $to"
    done
    for port in 27200 27201 27202; do
      docker exec "$prefix-net" mongosh --quiet --port "$port" --eval \
        "if(db.version()!=='$to') throw Error('wrong final version'); print(db.version())"
    done
    ;;
  status)
    shell 'print(EJSON.stringify(db.adminCommand({replSetGetStatus:1})))'
    for port in 27200 27201 27202; do
      docker exec "$prefix-net" mongosh --quiet --port "$port" --eval 'print(db.version())'
    done
    ;;
  stop)
    for port in 27200 27201 27202; do
      if docker container inspect "$prefix-$port" >/dev/null 2>&1; then docker rm -f "$prefix-$port" >/dev/null; fi
      if docker volume inspect "$prefix-$port" >/dev/null 2>&1; then docker volume rm "$prefix-$port" >/dev/null; fi
    done
    if docker container inspect "$prefix-net" >/dev/null 2>&1; then docker rm -f "$prefix-net" >/dev/null; fi
    ;;
  *) echo 'Usage: mongodb-deployment-env.sh start|stepdown|upgrade|status|stop' >&2; exit 2 ;;
esac
