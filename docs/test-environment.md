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
| Standalone (negative) | `mongodb://127.0.0.1:27182/` |
| MongoDB 7 replica set (negative) | `mongodb://127.0.0.1:27183/?directConnection=true` |
| Direct shard connection (negative) | `mongodb://127.0.0.1:27184/?directConnection=true` |
| Authenticated replica set | `mongodb://root:fixture@127.0.0.1:27185/?directConnection=true&authSource=admin` |

The replica set uses a direct connection because its advertised container-local
address differs from the host port. It is not a direct connection to a shard.
The sharded fixture has one config-server replica-set member and one shard
replica-set member. It supports setup tests; it does not simulate failover,
rolling upgrades or multiple shards. A separate replica set enables authentication
and tests limited namespace grants; `root` / `fixture` are public local-only test
credentials. Test commands are enabled for transaction failure injection.
Ports bind only to host loopback. The negative-version fixture uses `mongo:7`.

Remove these fixtures, their data, and their dedicated network with:

```sh
bash scripts/mongodb-test-env.sh stop
```

The script does not touch unrelated Docker resources. A failed startup retains
its containers for inspection; use the same stop command to clean them up.

Run the complete suite, including all integration fixtures:

```sh
MDBMV_TEST_URIS='mongodb://127.0.0.1:27180/?directConnection=true,mongodb://127.0.0.1:27181/' \
MDBMV_NEGATIVE_TEST_URIS='mongodb://127.0.0.1:27182/,mongodb://127.0.0.1:27183/?directConnection=true,mongodb://127.0.0.1:27184/?directConnection=true' \
MDBMV_AUTH_TEST_URI='mongodb://root:fixture@127.0.0.1:27185/?directConnection=true&authSource=admin' \
GOCACHE=/tmp/mdbmv-build go test -race -cover ./...
```

Without these environment variables, integration tests explicitly skip; a skipped
test is not acceptance evidence. The fixtures must be dedicated to this suite:
failure-injection tests temporarily configure server-wide `failCommand` failpoints.
Do not run another suite concurrently against them. Test databases have unique
names and are dropped through bounded cleanup contexts.

Observed server version for the 8.0 fixtures on 2026-10-29: **8.0.32**.
The support allowlist certifies the implemented setup boundary only. See
[scenario evidence](conformance.md) for the remaining engine obligations.

Cold-start verification: all dedicated containers/network were removed and
successfully recreated from zero on 2026-10-29, including authenticated replica-set
bootstrap. Cleanup was verified separately after the setup suite.
