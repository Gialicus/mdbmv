# Deployment conformance harness

These commands operate exclusively on dedicated test
containers. Never use production MongoDB connection strings for fault injection.
The existing single-member fixtures remain documented in
[test environment](test-environment.md).

## Elections and rolling patches

```sh
bash scripts/mongodb-deployment-env.sh start
bash scripts/mongodb-deployment-env.sh status
bash scripts/mongodb-deployment-env.sh stepdown
bash scripts/mongodb-deployment-env.sh upgrade
bash scripts/mongodb-deployment-env.sh status
bash scripts/mongodb-deployment-env.sh stop
```

The fixture has three data-bearing voters on loopback ports 27200–27202, with
connection string:

```text
mongodb://localhost:27200,localhost:27201,localhost:27202/?replicaSet=deploy09
```

Use topology discovery, without `directConnection=true`, so the borrowed driver
client can follow elections. Each member has its own Docker volume. A fourth
container supplies their shared network namespace, allowing the same advertised
localhost addresses to work from host tests and inside Docker on macOS/Linux.
Ports bind only to host loopback; authentication is disabled on this local fixture.
There are no host data mounts. Each member has a 0.25 GiB WiredTiger cache;
this is fixture tuning, not a process memory limit or production sizing advice.

Default images are pinned by digest in the script: MongoDB 8.0.16 initially and
8.0.32 after upgrade. Override `MDBMV_PATCH_FROM_IMAGE` and
`MDBMV_PATCH_TO_IMAGE` explicitly to test another image pair. `start` preserves
existing data and images; `stop` deletes only this fixture's named containers
and volumes. Use stop/start to repeat a complete upgrade from the initial patch.
Failed operations retain resources for inspection. Do not run two harness
commands or suites concurrently against this fixture.

`stepdown` uses a non-forced primary stepdown and asserts a different primary
is elected. `upgrade` checks the actual server/binary versions before replacing
members and refuses equal patches, downgrades and other release families. It
updates secondaries individually and the original primary last, retaining each
data volume. Roles are rechecked before stopping each member, and a current
primary is stepped down first. Each restarted member must become operational
before proceeding. Final checks require every member to report the target
version. This follows MongoDB's
[secondary-first patch procedure](https://www.mongodb.com/docs/v8.0/tutorial/upgrade-revision/).
Election and recovery times are bounded by the test harness, without promising
production convergence within a lease TTL.

## Engine deployment verification

`TestEngineConvergesAcrossStepdownAndRollingPatch` uses this fixture through
Engine Start/Health/Stop with majority reads/writes, a delivered-event guard
barrier and concurrent source/lookup updates throughout each maintenance command.
It checks the causal bound, unchanged checkpoint before application, non-regressing
sampled output, exact convergence after writes stop, recovered readiness and no
dead letters. Each run must start from the original patch; the upgrade deliberately
changes all member binaries and therefore cannot be repeated on the same data
fixture without stop/start.

```sh
bash scripts/mongodb-deployment-env.sh stop
bash scripts/mongodb-deployment-env.sh start
MDBMV_TEST_DEPLOYMENT=1 GOCACHE=/tmp/mdbmv-build \
  go test -count=1 -race -timeout=20m \
  -run '^TestEngineConvergesAcrossStepdownAndRollingPatch$' -v ./...
```

The other fixtures may run concurrently with this replica set, but never run
another suite against the same deployment during fault injection. The test
controls only this dedicated fixture; the opt-in flag is not an arbitrary target
URI. Its four-minute test deadline and per-command maintenance deadlines are
harness limits, not production performance promises. An unresolved commit may
require losing the tenure and waiting for safe reacquisition.

A failed old-primary cursor close can remain a collected cleanup diagnostic.
The deployment test permits only `ShutdownCleanupFailed` with infrastructure
causes after successful drain, verifies zero local streams and stopped health,
checks a second Stop is a no-op and confirms the borrowed client is usable.
It rejects drain failure, unrelated cleanup causes and incomplete convergence.
This preserves the shutdown error contract instead of discarding diagnostics.

`TestEngineRetriesClosedConnectionsBeyondRound` runs on the ordinary replica set
and mongos fixtures, closes eight real aggregate connections with failCommand
and requires convergence beyond a two-attempt retry round without dead letters.

`TestEngineShardedInputsConvergeAcrossLeadership` runs through mongos on the
existing two-shard fixture. Both inputs use ranged `_id`; source and lookup data
are deliberately placed on different shards. It checks numeric-equivalent
`_id` duplicate rejection, transaction-scoped lookup and majority commit commands,
event causal bounds, lookup fan-out, standby admission rejection, increasing
fences on Engine takeover and source relation changes after takeover. The physical
causal-shard pause and suspended old-writer guard tests additionally prove the
causal and fencing protocols. See the complete
[scenario matrix](conformance-matrix.md) and [run evidence](conformance.md).
The sharded fixture has single-member shard/config sets; a rolling upgrade of
the entire sharded cluster is outside this tested workload.

## Complete suite

Start both fixture scripts from clean resources, then run the existing complete
command in [test environment](test-environment.md) with
`MDBMV_TEST_DEPLOYMENT=1`, `-count=1` and `-timeout=20m` as well. Keep
`MDBMV_TEST_CAUSAL_LAG=1` enabled. Missing environment flags explicitly skip
the respective tests and do not establish acceptance. Stop both dedicated
fixture scripts after recording results; no unrelated Docker resources are used.

## Runtime and operator documentation

The implementation targets only the explicit 8.0 allowlist. The
[release manifest](supported-releases.json) records the verified scope, and
[driver mapping](driver-capabilities.md) describes BSON, sessions, causal bounds,
transaction labels and finite cursor iteration. A higher server version alone
does not imply compatibility. Support is limited to the recorded versions, topology profile and tested workloads.

The engine is eventually consistent; refresh output is visible incrementally.
Unresolved durable dead letters are observable completeness exceptions. Reserve
output/internal collections exclusively for mdbmv. See
[setup and permissions](setup.md), [stream resource bounds](source.md),
[refresh staging and scan bounds](refresh.md), and
[health, observer and shutdown budgets](lifecycle.md).

For namespace changes or broken state, stop every instance, diagnose and repair
the underlying problem, then follow the explicit fenced
[offline repair procedure](errors.md#supported-maintenance-operation). Restart
does not silently repair incompatible state. For ordinary primary elections and
supported patch maintenance, preserve the database and positions and allow the
driver and engine to retry; monitor cached health and durable dead letters.
The [error mapping](errors.md) distinguishes infrastructure retry, history
recovery, isolated document failures and broken state. A full conformance claim
requires all specification §16.2 rows to pass on each claimed server family.
