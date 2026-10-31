# MongoDB integration fixtures

The separate [three-voter election and rolling-patch harness](deployment-testing.md)
uses ports 27200–27202. Its opt-in Engine test requires a fresh initial-patch fixture for each full run.

Run `bash scripts/mongodb-test-env.sh start` from the repository root with Docker
access. It creates dedicated `mdbmv-ticket02-*` containers and network, using the
locally available `mongo:8.0` image (observed version **8.0.32**). It can be rerun
to start the same fixtures. There are no persistent host mounts. The image tag
tracks 8.0 patches; record `db.version()` with every acceptance run.

| Fixture | Connection string |
| --- | --- |
| Single-node replica set | `mongodb://127.0.0.1:27180/?directConnection=true` |
| Two-shard cluster through mongos | `mongodb://127.0.0.1:27181/` |
| Standalone (negative) | `mongodb://127.0.0.1:27182/` |
| MongoDB 7 replica set (negative) | `mongodb://127.0.0.1:27183/?directConnection=true` |
| Direct shard connection (negative) | `mongodb://127.0.0.1:27184/?directConnection=true` |
| Authenticated replica set | `mongodb://root:fixture@127.0.0.1:27185/?directConnection=true&authSource=admin` |

The replica set uses a direct connection because its advertised container-local
address differs from the host port. It is not a direct connection to a shard.
The sharded fixture has one config-server replica-set member and two single-member shard replica sets. The second shard was added for
ticket 04’s physical CAUSAL-01 pause test. Both shards use a one-second periodic
noop interval so an idle shard does not hold up change-stream high-water marks
for the default ten-second interval. This is fixture tuning, not an engine
requirement. It does not simulate elections or
rolling upgrades. A separate replica set enables authentication
and tests limited namespace grants; `root` / `fixture` are public local-only test
credentials. Test commands are enabled for transaction failure injection.
Ports bind only to host loopback. The negative-version fixture uses `mongo:7`.

Remove these fixtures, their data, and their dedicated network with:

```sh
bash scripts/mongodb-test-env.sh stop
```

The script does not touch unrelated Docker resources. A failed startup retains
its containers for inspection; use the same stop command to clean them up.

Run the protocol and lifecycle suite on these fixtures (deployment acceptance
adds the three-voter fixture and flags in the complete command below):

```sh
MDBMV_TEST_CAUSAL_LAG=1 \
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
The support allowlist is limited to the tested family and deployment profile. See
the [current scenario matrix](conformance-matrix.md), [release manifest](supported-releases.json)
and [run evidence](conformance.md) for the verified Engine scope.

Cold-start verification: all dedicated containers/network were removed and
successfully recreated from zero on 2026-10-29, including authenticated replica-set
bootstrap. Cleanup was verified separately after the setup suite.

## Physical causal-lag fixture

`MDBMV_TEST_CAUSAL_LAG=1` enables
`TestSourcePausedShardCannotCompleteCausalPrefix` through mongos. This test moves
only its own lookup chunk to the shard opposite the database primary, waits for a
source event, and uses `docker pause` on that lookup shard. It asserts an event
causal bound on the first guard and no output/checkpoint while a lookup read
cannot complete, then unpauses and checks convergence. Source and owned state
remain on the other shard. The test always registers bounded unpause cleanup;
run it only against the dedicated containers created by this script, with Docker
socket access. Its replica-set branch intentionally skips. Without the flag,
this physical scenario explicitly skips and is not acceptance evidence.

If the test process is killed without running cleanup, run `docker unpause` for
the paused dedicated `mdbmv-ticket02-shard` or `mdbmv-ticket02-lagshard` before
reusing the fixture, or stop/recreate the dedicated fixtures. Do not run another
suite concurrently during server fault injection or shard suspension.

## Complete deployment acceptance run

Create a fresh three-voter fixture in addition to the fixtures above, and enable
both deployment and physical-shard flags. `-count=1` disables cached results.

```sh
bash scripts/mongodb-deployment-env.sh stop
bash scripts/mongodb-deployment-env.sh start
MDBMV_TEST_DEPLOYMENT=1 \
MDBMV_TEST_CAUSAL_LAG=1 \
MDBMV_TEST_URIS='mongodb://127.0.0.1:27180/?directConnection=true,mongodb://127.0.0.1:27181/' \
MDBMV_NEGATIVE_TEST_URIS='mongodb://127.0.0.1:27182/,mongodb://127.0.0.1:27183/?directConnection=true,mongodb://127.0.0.1:27184/?directConnection=true' \
MDBMV_AUTH_TEST_URI='mongodb://root:fixture@127.0.0.1:27185/?directConnection=true&authSource=admin' \
GOCACHE=/tmp/mdbmv-build go test -count=1 -race -cover -timeout=20m -json ./...
bash scripts/mongodb-deployment-env.sh stop
bash scripts/mongodb-test-env.sh stop
```

The deployment test performs the actual rolling replacement. `start` alone
preserves existing member versions, so its preceding `stop` is necessary for a
repeatable complete upgrade. Result reports must identify the tested versions,
skipped branches and test revision. All controls require Docker socket access.
