# MongoDB Go driver capability mapping

Research date: 2026-10-29. Contract: [specification revision 2](../spec.md).
Status: setup capabilities are implemented and exercised on driver v2.9.2 with MongoDB 8.0.32 replica set and mongos. Ticket 03 also exercises fenced batch materialization and causal session transfer;
[writer API and limits](writer.md). Ticket 04 adds verified source streams, bounded buffers and prefix checkpoints;
[source processing](source.md). Lookup streams and full refresh are implemented; ticket 07 adds origin-aware
isolation, dead letters and offline repair. [Setup API and tested mappings](setup.md).
Ticket 08 verifies automatic renewal, Engine lifecycle, cached health, observer
delivery and bounded shutdown; see [lifecycle](lifecycle.md). Ticket 09 provides
the [three-voter deployment harness](deployment-testing.md) and Engine tests for
actual elections, rolling patches and sharded inputs; see the
[scenario matrix](conformance-matrix.md) and [run evidence](conformance.md).

## Version selection and support policy

The database adapter pins `go.mongodb.org/mongo-driver/v2` to **v2.9.2**. The upstream latest-release endpoint resolves to that tag; the release includes session timeout inheritance and BSON validation fixes. The release observation is historical; local installation and setup integration are now verified. [Official release](https://github.com/mongodb/mongo-go-driver/releases/tag/v2.9.2), [release notes](https://www.mongodb.com/docs/drivers/go/current/reference/release-notes/).

Only MongoDB **8.0** is initially targeted. The embedded setup allowlist explicitly enables 8.0 and rejects unknown release families. The upstream driver compatibility range is broader than the engine's deployment contract. Additional families require running the complete acceptance matrix, not merely comparing version numbers. See [support manifest](supported-releases.json).

## Driver mapping

| Contract capability | Driver mechanism | Implementation obligation |
| --- | --- | --- |
| Lossless BSON IDs, tokens, projected values | `bson.Raw`, `bson.RawValue`, ordered `bson.D` | Retain the type byte plus original value body for raw identity and episode hashing. Preserve embedded field order. Copy bytes when ownership crosses cursor iterations. Never use JSON/EJSON as a BSON round trip. |
| Numeric server equality and binary collation | Server predicates containing a literal `bson.RawValue`; explicit simple collation on applicable operations | Keep raw identity separate from MongoDB equality. Find source existence using server matching, rather than subtracting raw keys from batch results. |
| Causal sessions and transfer across replacement | `Client.StartSession`, `Session.AdvanceOperationTime`, `Session.OperationTime`, `mongo.NewSessionContext`; session causal-consistency option | Maintain a per-view maximum `(T,I)` timestamp from acquisition, event requirements and completed transactions. Advance the session before its next operation/transaction. Copy operation time before ending a session. Never use a session concurrently. |
| Snapshot/majority transactions | `Session.StartTransaction` with transaction read concern, write concern and read preference options; `CommitTransaction` and `AbortTransaction` | Snapshot read concern, majority write concern, primary read preference at transaction scope; lease guard is first statement. Prefer the explicit transaction API to keep bounded retry/unknown-outcome handling under engine control. |
| Majority reads outside transactions | Derived database/collection handles configured with majority read concern and primary read preference | Caller client remains borrowed. Metadata commands need their own documented command semantics; do not blindly append unsupported read concerns. |
| Change streams | `Collection.Watch`, `ChangeStream.Current`, `ResumeToken`, `TryNext`, `RemainingBatchLength`, `SetBatchSize` | One owner per stream; opaque raw token copies; stable options/pipeline; event `_id` and `clusterTime` drive publication. Durable positions belong to the engine, not the driver's current token cache. |
| Bounded queries and scans | `Find`/`Aggregate` batch size, `Cursor.Next`, `RemainingBatchLength`, `SetBatchSize`, `Close` | Reserve capacity before fetching another driver batch. Count driver-prefetched results as resident items. Avoid `Cursor.All`. Use an ascending `_id` index cursor across all BSON types. |
| Finite operations and cancellation | Explicit `context.WithTimeout` on every database operation and cursor iteration | Client settings are borrowed and may be unbounded. Cleanup uses its own bounded context after intake cancellation. Join engine tasks before returning from stop. |
| Error classification | `mongo.ServerError.HasErrorLabel`, concrete command/write errors, `mongo.IsNetworkError`, `mongo.IsTimeout`, `errors.Is` | Labels precede origin-based document attribution. Do not classify by message text. The [implemented code/label mapping](errors.md) documents conservative attribution. |

BSON APIs and type contracts are documented in the [versioned BSON package](https://pkg.go.dev/go.mongodb.org/mongo-driver/v2@v2.9.2/bson). Session, cursor, transaction and error APIs are documented in the [versioned mongo package](https://pkg.go.dev/go.mongodb.org/mongo-driver/v2@v2.9.2/mongo). Cancellation across server selection, connection establishment and socket I/O is described by the [Go driver context guide](https://www.mongodb.com/docs/drivers/go/current/context/).

## Causal lower bound: implementation evidence and required proof

Advancing operation time alone would be insufficient if the first transaction statement omitted `afterClusterTime`. In the pinned source, `Operation.addReadConcern` uses the transaction's read concern on transaction start and adds session operation time as `afterClusterTime` for a causally consistent session. This includes a transaction whose first statement is the lease-guard write. This source inspection supports the proposed mapping; `TestWriterTransfersCausalChainAcrossSessions` now verifies the first guard's wire read concern and current-state results on both deployments (CAUSAL-02 at the writer boundary). Ticket 04 additionally verifies delivered-event bounds and a physically paused
lookup shard on a second shard through mongos (CAUSAL-01). Ticket 09 verifies
the event bound before actual replica elections with Engine processing. Do not use the session option for snapshot *sessions*, which is distinct from transaction snapshot read concern. [Pinned operation implementation](https://raw.githubusercontent.com/mongodb/mongo-go-driver/v2.9.2/x/mongo/driver/operation.go).

Use explicit commit retries for `UnknownTransactionCommitResult`, retaining the same session/transaction and blocking later view transactions. On exhausted resolution budget, invalidate the tenure and reacquire before replay. `WithTransaction` owns retries and can rerun its callback; it is not a substitute for the engine's retry-round and tenure-loss protocol. [Pinned session implementation](https://raw.githubusercontent.com/mongodb/mongo-go-driver/v2.9.2/mongo/session.go).

## Stream ownership and memory

The pinned stream implementation stores driver batches and resumable state; `Current` is valid only until the next iteration. It is not goroutine-safe. Keep one iteration owner and application-owned copied events in delivery order. Before fetching a batch, ensure remaining raw-event capacity covers its configured size. During refresh staging, pause fetches at capacity; scan progress must not depend on freeing staged events. A cached resume token can cover a post-batch barrier only after all earlier delivered events complete. Automatic driver resume never authorizes an engine checkpoint. [Pinned change-stream implementation](https://raw.githubusercontent.com/mongodb/mongo-go-driver/v2.9.2/mongo/change_stream.go).

`maxAwaitTime` must fit below the finite iteration timeout; driver timeout rules distinguish per-iteration change-stream timeouts from a lifetime deadline. The adapter must test its reopen/cancellation strategy with the pinned release. [Driver timeout specification](https://github.com/mongodb/specifications/blob/master/source/client-side-operations-timeout/client-side-operations-timeout.md).

## Read-only preflight and permissions

Use `buildInfo`/`hello` for release/topology/session capabilities, full `listCollections` metadata for ordinary collection options and UUIDs, and `listIndexes` for required indexes/unsupported options. Full metadata needs the relevant privileges; an authorized-name-only listing is insufficient to validate the profile. [MongoDB 8.0 listCollections](https://www.mongodb.com/docs/v8.0/reference/command/listCollections/).

`connectionStatus: 1, showPrivileges: true` reports authenticated users' resource/action grants. A read-only permission checker can evaluate those grants before DDL, including namespace-specific and wildcard resources. It must handle authentication-disabled deployments explicitly and fail when the required capability cannot be established. A successful read does not prove write, collection-creation or index-creation authorization. [connectionStatus](https://www.mongodb.com/docs/v8.0/reference/command/connectionStatus/).

The eventual privilege matrix needs source/lookup `find` and `changeStream`; engine-owned output/internal `find`, `insert`, `update`, `remove`; setup `createCollection`, `createIndex`, `listCollections`, `listIndexes`; and metadata permissions needed for sharding inspection. Compute grants against actual resources, not role names. This list is planning guidance and needs executable preflight tests. [MongoDB privilege actions](https://www.mongodb.com/docs/v8.0/reference/privilege-actions/).

Exact sharding-key inspection needs an explicit, tested metadata strategy through mongos. `config.collections` exposes routing metadata, but MongoDB labels the config schema internal and changeable. Do not assume `listCollections` proves the exact shard key. An adapter using config metadata must isolate that dependence to the targeted server family, request read-only metadata access, validate document shape and fail closed. This is a preflight implementation risk, not proof that sharding is supported. [MongoDB config database reference](https://www.mongodb.com/docs/v8.0/reference/config-database/).

MongoDB 8.0 documents `$lookup` inside transactions targeting sharded collections, so this core requirement has a documented server capability. DEPLOY-02 now exercises the Engine pipeline on physically separated sharded inputs,
complementing the suspended-shard and old-writer fencing tests. [MongoDB 8.0 lookup reference](https://www.mongodb.com/docs/v8.0/reference/operator/aggregation/lookup/).

## Gaps and feasibility findings

No normative contradiction was established by this review. The following are unresolved implementation/verification obligations:

- Metadata and permission preflight must prove the exact collection profile without writes, including encryption and shard keys. Limited database CRUD privileges alone are insufficient.
- The writer serializes commit resolution and locally revokes an unresolved tenure; its injected lost-acknowledgement test passes. Source checkpoint commitId reconciliation is verified in ticket 04. Local cancellation does not prove server abortion.
- Writer projection uses `$type` missing detection and separate projected lookups in one snapshot; BSON undefined and 9 MiB unused source/foreign fields are covered. Ticket 07 adds singleton isolation and origin-aware classification; see
  [error mapping and operator recovery](errors.md).
- Full-refresh scanning, staging, catch-up and interruption are exercised by ticket 06; see [refresh](refresh.md) and [conformance](conformance.md).
- The source scenario report also records 8.0 source-stream evidence in both topologies. The current [matrix](conformance-matrix.md) maps every required scenario; final
  run and review evidence is recorded in [conformance](conformance.md).
- Earlier sandboxed attempts failed at Go proxy DNS, Docker socket access and Git initialization. A later retry with sandbox escalation succeeded for all three. The environment is now reproducible via `scripts/mongodb-test-env.sh`; setup evidence is recorded separately from pending full-engine acceptance.
