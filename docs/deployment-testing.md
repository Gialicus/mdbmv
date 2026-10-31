# Deployment conformance harness

Ticket 09 is in progress. These commands operate exclusively on dedicated test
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

## Evidence boundaries

2026-10-31 harness smoke check: three MongoDB 8.0.16 members started, explicit
stepdown changed primary, and rolling replacement retained the volumes and
ended with three members reporting 8.0.32. This proves fixture operation only.
DEPLOY-01 still requires an active Engine workload with assertions for safe
retries, no spurious dead letters and eventual output convergence across both
stepdown and patch replacement. No Engine deployment acceptance is inferred
from the harness smoke check.

DEPLOY-02 requires the public Engine with ranged `_id` sharded source and lookup
inputs through mongos, with data on distinct shards, alongside the existing
causal-pause, transaction and fencing tests. The current writer-only sharded
test does not alone establish this final deployment obligation. See
[scenario evidence](conformance.md).

The proposed public test boundaries are Engine Start/Stop/Health and observable
MongoDB output, with external harness fault controls. New tests await the TDD
boundary confirmation requested for ticket 09. Existing fixtures and tests are
unchanged.

## Runtime and operator documentation

The implementation targets only the explicit 8.0 allowlist. The
[release manifest](supported-releases.json) records the verified scope, and
[driver mapping](driver-capabilities.md) describes BSON, sessions, causal bounds,
transaction labels and finite cursor iteration. A higher server version alone
does not imply compatibility. Harness versions are not full-engine certification.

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
