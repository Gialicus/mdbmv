# MongoDB integration fixtures

Run `bash scripts/mongodb-test-env.sh start` from the repository root with Docker
access. It creates dedicated `mdbmv-ticket02-*` containers and network, using the
locally available `mongo:8.0` image (observed version **8.0.32**). It can be rerun
to start the same fixtures. There are no persistent host mounts. The image tag
tracks 8.0 patches; record `db.version()` with every acceptance run.

| Fixture | Connection string |
| --- | --- |
| Single-node replica set | `mongodb://127.0.0.1:27180/?directConnection=true` |
| Single-shard cluster through mongos | `mongodb://127.0.0.1:27181/` |

The replica set uses a direct connection because its advertised container-local
address differs from the host port. It is not a direct connection to a shard.
The sharded fixture has one config-server replica-set member and one shard
replica-set member. It supports setup tests; it does not simulate failover,
rolling upgrades, multiple shards, or authentication. Test commands are enabled
for future failure injection. Ports bind only to host loopback.

Remove these fixtures, their data, and their dedicated network with:

```sh
bash scripts/mongodb-test-env.sh stop
```

The script does not touch unrelated Docker resources. A failed startup retains
its containers for inspection; use the same stop command to clean them up.

Verification on 2026-10-29: replica-set initiation and primary election succeeded;
mongos reported `isdbgrid`, version `8.0.32`, and one registered shard. No engine
setup acceptance tests have been written or run yet. Fixture availability does
not add a family to the runtime support allowlist.
