# Materialized View Engine — Implementation Specification

Specification revision: **2**. Persistence schema: **2**. Configuration fingerprint: **2**.

## 1. Contract and scope

This document specifies a MongoDB current-state materialized-view engine. It is the implementation contract for humans and AI agents, independent of programming language, runtime, driver API, package manager, and repository structure.

**MUST**, **MUST NOT**, **SHOULD**, **SHOULD NOT**, and **MAY** express requirement levels. A conforming implementation satisfies every MUST/MUST NOT and the acceptance scenarios in §16. Unless explicitly qualified as advisory, SHOULD, or MAY, behavioral rules, algorithm steps, and table outcomes are normative requirements. Conceptual operations and MongoDB notation describe semantics; they do not mandate a JavaScript runtime. Examples illustrate the surrounding normative rules. An apparent contradiction must be reported and resolved in the specification before dependent implementation, rather than silently weakening an invariant.

### 1.1 Observable guarantees

For each configured view, the engine eventually maintains one output document per existing source document, with the same `_id` and the projection defined in §5. Source and lookup changes cause recomputation from current database state. Events are notifications, not historical patches.

Convergence assumes a supported deployment, exclusive engine ownership of output/internal collections, eventual availability, sufficient processing capacity and oplog retention, and eventually stable source/lookup data. Durably dead-lettered documents are an explicit, observable exception. The engine provides neither an atomic replacement of the whole view nor instantaneous consistency while data changes.

A committed stream position covers a contiguous prefix whose work was applied or durably dead-lettered. A crash can repeat work; repeated work is safe. Leadership fencing prevents transactions from an earlier tenure from committing after a newer tenure has acquired the lease.

### 1.2 Binding product decisions

| Concern | Decision |
| --- | --- |
| Materialization | Transactional replacement/deletion with a lease guard. No `$merge` or `$out`. |
| Leadership | Always use a renewable MongoDB lease and fencing, including single-process installations. |
| Initial population | Full refresh when no complete, usable resume state exists. |
| Takeover | Full refresh by default; optional resume when durable state is complete and compatible. |
| History loss | Restart a full refresh of the entire view. |
| Interrupted refresh | Restart the entire refresh from a new boundary; never resume a partially completed scan. |
| Observed namespace drop/rename/invalidation | Mark the view broken; require operator repair and a new full refresh. |
| Infrastructure failures | Retry without discarding events or dead-lettering arbitrary source IDs. |
| Document failures | Isolate a source ID, then apply the document error policy. |
| Collation | Explicit simple binary collation throughout; reject incompatible collection defaults. |
| MongoDB sharding | Through mongos; constraints in §2.1. |
| Broken state | Durable when the current leader can persist it; never cleared implicitly by restart. |
| Scope | Same database only; no custom transformations, cascaded views, schema migration, historical replay, or automatic DDL repair. |

Revision 2 intentionally removes `disableLock`, replaces ambiguous retry behavior, and narrows deployment assumptions to those that can be validated. Expanding these decisions requires a specification change and corresponding conformance scenarios.

### 1.3 Terms

| Term | Meaning |
| --- | --- |
| View | Configured output collection. |
| Observed collection | Source or a distinct lookup collection used by the view. |
| Position | Opaque event/checkpoint token with `resumeAfter`, or a BSON Timestamp with `startAtOperationTime`. |
| Prefix | Events received from one stream, in delivery order, through a specific position. |
| Checkpoint | Majority-durable advancement of a stream position after completion of its prefix. |
| Fence | BSON Int64 identifying a leadership tenure; strictly increases on acquisition. |
| Epoch | Local generation invalidating readers, snapshots, and callbacks after reset/loss. |
| Resume generation | Durable per-stream generation invalidating older checkpoint operations. |
| Work slot | One resident ID entry in a pending buffer, detached snapshot, or fan-out block. |
| Writer coordinator | Per-view serialization of materialization transactions and refresh transitions. |
| Broken | Processing is unsafe without configuration, data, deployment, or operator repair. |

## 2. Deployment, consistency, and driver obligations

### 2.1 Supported deployment

The minimum server release family is MongoDB **8.0**. Each implementation MUST ship an explicit tested release-family allowlist, including 8.0, and document its driver/server compatibility policy. A version number greater than 8.0 alone does not imply support. Support policy updates are release work; startup MUST NOT perform an external end-of-life lookup.

Startup MUST establish server version, transaction/change-stream support, and topology before launching processing. Standalone servers and direct connections to individual shards are unsupported. A sharded cluster MUST be accessed through mongos.

All configured and internal collections MUST belong to the supplied database. The supported collection profile is:

- Source/lookup collections already exist as ordinary collections; empty collections are valid. Views, time-series, capped collections, and encrypted join fields are outside this revision.
- Source/lookup collections are unsharded, or sharded with the exact ranged shard key `{ _id: 1 }`. This restriction provides globally unique `_id` identity without a separate application-level assumption. Other shard keys are rejected.
- Output and internal collections are unsharded ordinary collections, with no TTL index. Existing incompatible collection options or validators fail preflight. Output collections are exclusively owned by this engine; their contents may be replaced or deleted during refresh.
- Every involved collection has simple binary default collation. Operations explicitly request `{ locale: "simple" }` where applicable. No locale-specific comparison is supported in this revision.
- Output collections have only their required `_id_` index or additional non-unique indexes. Additional unique indexes/validators are unsupported, because they can reject a valid projection.
- The engine MUST NOT alter source/lookup schema, shard keys, indexes, or collation. It SHOULD report missing indexes that make fan-out expensive.

The implementation MUST verify this profile and required permissions in read-only preflight. It MUST create missing output/internal collections before beginning materialization transactions. It MUST NOT silently drop, rename, reshard, or replace existing collections/indexes.

### 2.2 Read/write consistency

Use primary read preference for engine operations. Outside transactions, data and persistence reads use majority read concern. Transactions use snapshot read concern and majority write concern; concerns are set at transaction scope, not on individual commands inside the transaction. All durable standalone writes use majority write concern.

A recomputation triggered by an event MUST read a state causally at least as new as that event's `clusterTime`. A fan-out query has the same lower bound. Otherwise, an event could be checkpointed after reading a state predating its change. Track the maximum required BSON Timestamp in each buffer/block; timestamps may be compared, opaque resume tokens may not.

Implementations MUST transfer the required operation time into a causally consistent session and use the driver's supported causal read/transaction facilities, or an equivalent documented mechanism. Transactions must also follow the preceding successful materialization transaction for that view causally, so processing another stream cannot regress the output to an older snapshot. For a new leader, include the acquisition operation time in this causal chain. Preserve this chain across session replacement. Read failures caused by an unavailable causal lower bound are infrastructure failures, not document failures.

Projection reads, existence determination, output writes, and dead-letter resolution for a batch MUST occur in the same transaction. Full-refresh enumeration can use bounded majority reads outside those transactions; each enumerated ID is recomputed transactionally.

### 2.3 Time and finite operations

MongoDB server time is authoritative for lease expiry, heartbeat timestamps, and durable timestamps. Filters comparing expiry use `$expr` or equivalent server evaluation; updates assigning server time use aggregation-pipeline updates or equivalent server operators. The literal string `"$$NOW"` in an ordinary `$set` is not a timestamp. Inject configuration strings into expression contexts as literal values.

Use a monotonic process clock for scheduling, retry delay, observation freshness, and shutdown deadlines. Client wall time never grants or extends leadership. BSON Timestamp positions and BSON Date timestamps are distinct types.

Every engine database operation MUST have a finite timeout/cancellation path. Driver adapters MUST expose lossless BSON, sessions, transaction error labels, opaque stream tokens, operation times, and bounded cursor iteration. Document how each capability maps to the chosen driver. Startup fails when a required capability cannot be provided safely.

## 3. Public API and lifecycle

The public operations are conceptual; language-idiomatic syntax and asynchronous or synchronous interfaces are allowed.

| Operation | Contract |
| --- | --- |
| `start(database, configurations, observer?)` | Validate, preflight, initialize, and launch lifecycle tasks. Returns after setup, not after all views are ready. |
| `stop({ force = false, timeoutMs = 30000 }?)` | Stop intake, optionally drain, stop tasks, and release owned resources/leases (§13). |
| `refreshFullView(viewName)` | Current leader performs and awaits a new full refresh (§11). |
| `health()` | Return an immutable, nonblocking snapshot of cached lifecycle/view observations (§14). |

The supplied database/client is borrowed. The engine owns its sessions, cursors, and tasks; it MUST NOT close the caller's client or unrelated resources. It MUST NOT create network listeners, read environment variables, register signal handlers, or create files as implicit runtime behavior.

### 3.1 Lifecycle transitions

| State/event | Result |
| --- | --- |
| Stopped + `start` | Enter starting; generate a new globally unique instance identifier. |
| Starting + another `start` | Await the in-progress result; if successful return AlreadyStarted, otherwise return its startup error. Do not silently accept a second call's arguments. |
| Running + `start` | `AlreadyStarted`. |
| Starting + `stop` | Await startup completion/failure, then stop if necessary. |
| Running + `stop` | Enter stopping; concurrent stop calls share this shutdown result. |
| Stopping + `start` | Await shutdown, then attempt a new start. |
| Stopped + `stop` | Successful no-op. |
| Failed startup | Stop all launched tasks and release owned resources; return to stopped. |
| Completed shutdown, including failed drain | Return to stopped; a new `start` is permitted. |

Lifecycle transitions MUST be serialized. Do not retain a reusable `instanceId` across starts. `health()` before the first start has `instanceId: null`, `live: false`, `ready: false`, and an empty views list. After shutdown it retains the last lifecycle's diagnostic snapshot with `live: false` and `ready: false`.

Concurrent explicit refresh requests for a view are serialized and each executes its own refresh after rechecking leadership and shutdown. Calls waiting when shutdown begins fail with `ShuttingDown`. A refresh already running may finish within the shutdown drain deadline; otherwise it is interrupted safely.

### 3.2 Stable public error codes

| Code | Meaning |
| --- | --- |
| `InvalidConfig` | Invalid logical configuration, option, or timeout argument. |
| `UnsupportedMongoDBVersion` | Unknown version or release family outside the allowlist. |
| `UnsupportedDeployment` | Unsupported topology, collection profile, or required driver capability. |
| `SetupFailed` | Infrastructure/authentication failure during preflight or initialization. |
| `IndexConflict` | Required index conflicts with existing keys/options/name. |
| `ConfigMismatch` | Persisted fingerprint differs from the requested normalized configuration. |
| `StateMismatch` | Incompatible persistence schema or malformed/incomplete durable state. |
| `AlreadyStarted` | Start requested while already running. |
| `UnknownView` | View is not configured in this lifecycle. |
| `NotLeader` | Explicit refresh requested without current leadership. |
| `BrokenView` | Requested view needs operator repair. |
| `ShuttingDown` | New work cannot begin during shutdown. |
| `LeaseLost` | A conditional lease/guard operation no longer authorizes this tenure. |
| `RefreshFailed` | An admitted refresh did not complete. |
| `ShutdownFlushFailed` | Accepted work or an active refresh could not be drained before shutdown. |
| `ShutdownCleanupFailed` | Owned resource cleanup reported a failure after local tasks stopped. |

Errors expose `code`, a diagnostic message, and an optional structured cause. Human-readable messages are not classification keys. Refresh admission checks occur in this order: lifecycle shutdown, configured name, broken state, leadership. Errors after admission use `RefreshFailed` with the underlying cause. Startup errors preserve specific validation/compatibility codes instead of wrapping everything in `SetupFailed`.

## 4. Configuration and canonical fingerprint

### 4.1 Logical shape

```text
MaterializedViewConfig {
  viewName: string
  source: { collection: string, fields: string[], fieldMapping?: map<string,string> | null }
  lookups?: [
    { collection: string, localField: string, foreignField?: "_id",
      as: string, fields: string[], fieldMapping?: map<string,string> | null }
  ]
  options?: ViewOptions
}
```

Unknown properties are invalid, including the removed `disableLock`. Omitted `lookups` means `[]`; omitted `options` means defaults. Explicit null is valid only where stated. `foreignField` defaults to `_id` and accepts no other value. Configuration inputs are copied/normalized; later caller mutation has no effect.

| Option | Default | Inclusive range / rule |
| --- | --- | --- |
| `debounceMs` | 200 | 0..86400000 |
| `throttleMs` | 500 | 0..86400000 |
| `maxWaitMs` | max(2000, resolved debounceMs) | debounceMs..86400000 |
| `maxBufferSize` | 10000 | 1..100000 work slots per observed stream |
| `maxInFlightEvents` | 1000 | 1..100000 prefetched/owned raw events per stream |
| `streamBatchSize` | 1 | 1..maxInFlightEvents |
| `flushTransactionBatchSize` | 100 | 1..1000 IDs; actual batches also respect available work slots |
| `lockTtlSeconds` | 60 | 10..86400 |
| `lockRenewIntervalMs` | 10000 | 1000..(lockTtlSeconds * 1000 / 3) |
| `operationTimeoutMs` | 5000 | 100..(lockTtlSeconds * 1000 / 3) |
| `retryMinMs` | 100 | 1..retryMaxMs |
| `retryMaxMs` | 10000 | retryMinMs..86400000 |
| `flushAttemptLimit` | 5 | 1..1000 attempts per infrastructure retry round |
| `poisonRetries` | 3 | 1..1000 consecutive isolated unknown document failures |
| `fullRefreshOnLeadership` | true | Boolean |

Every numeric option is a mathematical integer, rejecting booleans, strings, fractions, and non-finite values. Resolve defaults before cross-field validation. `stop.timeoutMs` is an integer in 0..86400000; it bounds draining, with the separate cleanup allowance in §13.

### 4.2 Validation phases

**Pure validation** covers every view before any database operation. **Read-only preflight** then checks server capabilities, namespace byte limits, collection profile, required metadata, and all existing fingerprints/schemas/indexes before any writes. An invalid view prevents the entire start. Setup may leave compatible collections/indexes created if a later infrastructure failure occurs; it must leave no processing tasks active.

Pure validation rejects:

- An empty configuration list, duplicate view names, more than 32 lookups per view, or more than 256 configured fields in any source/lookup field list.
- Any output name also used by a source, lookup, or another output across the configuration set. Cascaded materialized views are unsupported.
- The source collection also appearing as a lookup in the same view. Repeated lookup collections with distinct aliases are allowed.
- Empty/duplicate field lists; invalid paths; `_id` as an ordinary selected field; reserved path segments beginning `_mv_`.
- Mappings whose keys are not selected paths, or whose values are invalid output names.
- Collisions among mapped source root names and lookup aliases, or within one lookup subdocument. The same field name in different lookup subdocuments is valid.

Collection names are non-empty Unicode strings, excluding NUL, `.`, `$`, `|`, the `system` name, and names beginning `_mv_`. They must fit the connected server's namespace limits, counting database name, separator, and collection name as UTF-8 bytes during preflight.

Read paths are dot-separated non-empty segments. Each segment excludes NUL and `$`, and cannot begin `_mv_`. All-decimal segments are rejected: this revision does not mix array-index syntax with field traversal. An output name/lookup alias matches `^[A-Za-z_][A-Za-z0-9_]*$`, differs from `_id`, and does not begin `_mv_`. A dotted selected path therefore needs a valid mapped output name.

### 4.3 Normalization and fingerprint bytes

Normalize omitted/null/empty `fieldMapping` to null. Remove identity entries (`path` mapped to itself) before deciding whether the mapping is empty. Sort selected field arrays by Unicode scalar value; preserve lookup array order. All input strings must be valid Unicode scalar sequences; reject unpaired surrogates. Do not apply Unicode normalization.

The fingerprint payload has exactly this logical shape:

```text
{
  fpVersion: 2,
  viewName,
  source: { collection, fields: sortedFields, fieldMapping: normalizedMapping },
  lookups: [ { as, collection, fieldMapping: normalizedMapping,
               fields: sortedFields, localField } in configured order ]
}
```

`foreignField`, runtime options, instance identifiers, and database handles are excluded. Version 2 fixes the projection/collation semantics in this revision. A future incompatible change to those semantics MUST change `fpVersion`.

Canonical serialization is defined byte-for-byte:

1. Recursively sort object keys lexicographically by Unicode scalar value, not locale or UTF-16 code units. Preserve array order except the field-array normalization above.
2. Emit compact JSON with no whitespace outside strings. Emit the integer version as decimal `2`, and null as `null`.
3. Escape `"` as `\"` and backslash as `\\`. Encode U+0008/0009/000A/000C/000D as `\b`, `\t`, `\n`, `\f`, `\r` respectively.
4. Encode other U+0000..001F controls as lowercase `\u00hh`. Emit all other scalar values literally, including `/`, non-ASCII text, U+2028, and U+2029.
5. Encode as UTF-8, without BOM or trailing newline. Hash with SHA-256 and emit 64 lowercase hexadecimal characters.

This is a project-defined canonical format; a general-purpose serializer is usable only if it produces these exact bytes. Appendix A supplies golden fixtures. Configuration fingerprints are interoperability data, not a replacement for schema version checks.

## 5. BSON identity and projection

### 5.1 Distinct equality contracts

| Context | Required semantics |
| --- | --- |
| Buffer deduplication / episode hashing | Exact BSON type and value encoding, preserving embedded-document field order and binary subtypes. |
| Source existence / lookup matching / output mutation | MongoDB equality under simple collation, including numeric equivalence across BSON numeric types. |
| Choosing among lookup matches | MongoDB ascending `_id` order under simple collation. |
| Resume tokens | Preserve raw BSON; equality checks are allowed, ordering/decomposition is forbidden. |
| Projected values | Preserve BSON type/value and embedded field order; no JSON round trip. |

For example, Int32(1) and Int64(1) can occupy different deduplication entries while matching the same MongoDB document. This causes harmless repeated recomputation. ObjectId and its hexadecimal string never match. An implementation MUST NOT infer a missing source by subtracting raw BSON keys from a batch result: server equality and raw identity differ. Check existence with server matching, or use an equivalent association proven correct for numeric and embedded-document IDs.

An ID is usable when `documentKey` contains the `_id` member, including `_id: null`. Truthiness tests are invalid. Preserve any `_id` type legal in a supported MongoDB collection. A valid BSON type is not a document error merely because the host language lacks a convenient primitive representation.

### 5.2 Output document

For a current source document S, output consists of:

- `_id`, copied losslessly from S.
- Each selected source path, emitted under its mapped name or its original name when valid.
- One subdocument per lookup alias, containing every selected lookup path under its mapped output name.

Resolve selected paths using MongoDB aggregation field-path semantics, including traversal through arrays. A missing resolved value becomes BSON null; an existing null remains null. Existing arrays and other BSON values remain unchanged, including deprecated values if the driver can preserve them. Mapping changes the output name, not how the input path is traversed.

When no lookup matches, all configured fields inside its alias subdocument are null. When a lookup matches but one selected path is missing, only that output field is null. No unconfigured or engine metadata fields appear in output. Root/output field ordering is not contractual; embedded BSON values retain their own ordering.

### 5.3 Lookup relation

Each lookup uses MongoDB's native `localField`/`foreignField` equality-join semantics, with `foreignField: "_id"`, simple collation, and an additional exclusion of foreign `_id: null`. This includes scalar, array, and dotted-path traversal semantics. Multiple matches are sorted by `_id` ascending and limited to one. Missing/null local values and empty arrays produce no match; null array elements never select a null foreign ID.

Use the following semantic reference for the lookup stage, with an immutable wrapper around the original source document:

```js
{
  $lookup: {
    from: L.collection,
    localField: "_mv_source." + L.localField,
    foreignField: "_id",
    pipeline: [
      { $match: { _id: { $ne: null } } },
      { $sort: { _id: 1 } },
      { $limit: 1 }
    ],
    as: "_mv_join_" + lookupOrdinal
  }
}
```

Conceptually the source is first wrapped as `{ _mv_source: originalDocument }`. Every lookup reads this original source, never a preceding alias or temporary result. Final projection constructs a new document from the wrapper and selected foreign documents. This prevents a lookup alias from overwriting a source path needed by another lookup. Temporary names never escape the final projection.

The full foreign document need not be retained: implementations SHOULD project required paths server-side to avoid oversized intermediate documents. Intermediate amplification is not a document failure when the final configured projection fits: reduce intermediate fields or evaluate lookups separately within the same snapshot transaction. Missing-field detection must distinguish missing from other existing BSON values; `$ifNull` alone also converts undefined and therefore is not the general preservation rule. Native join semantics remain authoritative when optimizing the pipeline.

### 5.4 Source deletion and recreation

Within the materialization transaction, resolve the source by MongoDB `_id` equality. If it exists, replace/upsert the current projection, preserving the current source's actual `_id`. If absent, delete the matching output. If the source was recreated with the same database identity, current state wins. The transaction's source read decides between replacement and deletion; an independent stale read must not reverse that decision.

## 6. Durable state and initialization

Internal collection names are `_mv_leases`, `_mv_resume_tokens`, and `_mv_dead_letters`. All are unsharded with simple collation. Counters below are nonnegative BSON Int64 values. Never store fences/generations/revisions as floating-point numbers; fail closed with broken reason `CounterExhausted` before overflow.

### 6.1 Lease record

```text
{
  _id: viewName,
  schemaVersion: Int32(2), configFingerprint: string,
  inputIdentities: [{ collection: string, uuid: BSON UUID }],
  holder: string | null, fence: Int64, expiresAt: BSON Date,
  guardSeq: Int64,
  broken: boolean, brokenReason: string | null,
  needsRefresh: boolean,
  refreshGeneration: Int64,
  refresh: {
    phase: "none" | "preparing" | "scanning" | "reconciling" | "catchingUp",
    boundary: BSON Timestamp | null
  },
  holderReady: boolean, workPending: boolean, progressExpected: boolean,
  lastHeartbeatAt: BSON Date | null,
  lastProgressAt: BSON Date | null,
  updatedAt: BSON Date
}
```

Initial values: holder null, counters zero, expiry Unix epoch, broken false, needsRefresh true, refresh phase none/boundary null, holderReady/workPending/progressExpected false, activity timestamps null. `updatedAt` uses server time. `inputIdentities` contains the source first and then distinct lookup collections in configuration order.

### 6.2 Resume record

One record per `(viewName, collection)`:

```text
{
  _id: ObjectId, schemaVersion: Int32(2),
  viewName: string, collection: string, configFingerprint: string,
  resumeGeneration: Int64, revision: Int64,
  position: { kind: "uninitialized" }
         | { kind: "operationTime", value: BSON Timestamp }
         | { kind: "resumeAfter", value: opaque BSON token },
  lastCommitId: string | null,
  updatedAt: BSON Date
}
```

Initial generation/revision are zero; position is uninitialized. A checkpoint increments revision and assigns a new globally unique `lastCommitId`. A refresh increments every observed stream's generation and resets its revision/position as specified in §11. There is no generic upsert on a checkpoint path.

### 6.3 Dead-letter record

```text
{
  _id: ObjectId, schemaVersion: Int32(2),
  viewName: string, collection: string, sourceId: BSON,
  failureEpisode: string, errorClass: string,
  attempts: Int64,
  firstFailureAt: BSON Date, lastFailureAt: BSON Date,
  resolved: boolean, resolvedAt: BSON Date | null,
  message: string | null
}
```

`collection` is the originating observed stream; refresh failures use the source collection. Failure episodes and attempt semantics are defined in §12.3. Messages must be bounded and omit document payloads, secrets, and credentials.

### 6.4 Required indexes

| Collection | Name | Keys and options |
| --- | --- | --- |
| All internal/output collections | `_id_` | MongoDB's automatic unique `_id` index; verify, do not rename/recreate. |
| `_mv_resume_tokens` | `_mv_resume_view_coll_unique` | Unique `{ viewName: 1, collection: 1 }`. |
| `_mv_dead_letters` | `_mv_deadletter_unique` | Unique `{ viewName: 1, collection: 1, failureEpisode: 1 }`. |
| `_mv_dead_letters` | `_mv_deadletter_unresolved` | Non-unique `{ viewName: 1, resolved: 1 }`. |

Required secondary indexes use simple collation, with no partial, sparse, or TTL options. Validate both named and equivalent-key existing indexes. A conflicting required name/options, or an equivalent index under a different name that prevents creation, fails with `IndexConflict`; never silently rename/drop indexes.

### 6.5 Initialization and compatibility

After all read-only preflight succeeds, create/validate required collections and indexes. For a new view, insert its initial lease and all initial resume records atomically in a transaction. Initialization is the sole exception to the fence-guard rule: it creates previously absent state and never writes output or replaces existing state.

If concurrent initialization loses a duplicate-key/write-conflict race, abort that transaction and reread durable state with majority concern. Adopt it only when the lease, all expected resume records, schemas, fingerprints, and input identities match. A missing document is an absent read result, not automatically `NamespaceNotFound`. Repeated infrastructure failures follow bounded retry rounds; startup failure leaves no tasks active.

For existing state, any fingerprint mismatch fails startup with `ConfigMismatch`; incompatible schemas, missing records, unexpected stream records, or malformed positions fail with `StateMismatch`. Changed input UUIDs fail with `StateMismatch`. Revision-1 state requires an explicit operator migration; this revision does not infer one.

Repeat compatibility checks before acquisition and before opening streams. A mismatch found after start makes that instance's view locally broken and prevents acquisition/output writes. It MUST NOT modify an active compatible holder's lease. When a current fenced leader detects corruption, it also persists broken state if possible.

## 7. Leadership and fencing

### 7.1 Acquisition, renewal, and release

Acquire with one atomic conditional server-side update matching the expected schema/fingerprint, `broken: false`, and `(holder == null OR expiresAt <= serverNow)`. Increment fence, set holder to this lifecycle's instance identifier, set expiry to serverNow + TTL, set holderReady/workPending/progressExpected false, and initialize heartbeat/progress to serverNow. Return the post-image. Preserve refresh phase, boundary, needsRefresh, and every resume generation/position.

An absent result is not leadership. Observe state and retry after an interruptible delay. An unexpired lease is never forcefully stolen. A lease may be reacquired by the same lifecycle only as a new tenure with a new fence and fresh runtime epochs.

Renewal matches holder, fence, fingerprint, `broken: false`, and `expiresAt > serverNow`. Set expiry and heartbeat with server time, and persist a cached summary of holderReady/workPending/progressExpected. Progress timestamps are written when the associated progress or observation-window transition actually occurs; renewal alone does not advance them. A zero match or an unconfirmed renewal after its operation deadline causes local lease loss. Client clocks cannot turn uncertainty into leadership.

Release matches holder and fence; set holder null, expiry Unix epoch, holderReady false. It preserves durable refresh/recovery state. A release error does not justify an unconditional write; natural expiry remains safe.

### 7.2 Transaction guard

Every transaction that mutates output, resolves/creates dead letters, advances positions, or changes refresh state MUST first conditionally update the lease in the same transaction:

```text
match:
  _id == viewName AND holder == instanceId AND fence == capturedFence
  AND configFingerprint == expectedFingerprint AND broken == false
  AND expiresAt > serverNow
write:
  guardSeq += 1; updatedAt = serverNow
require:
  matchedCount == 1
```

A zero match aborts with `LeaseLost`. Updating the shared lease forces conflict with acquisition/renewal and fences transactions on takeover. Serialize local lease operations with the writer coordinator where needed to avoid self-inflicted contention; do not suppress conflicts with other instances.

Expiry is checked when the transaction guard executes. A transaction admitted before expiry may finish after expiry if no newer acquisition wins the conflicting lease write; this does not authorize another transaction. The strict guarantee is that a former tenure cannot commit after a newer acquisition has committed. No requirement claims that server commit time can be predicted by a client-side expiry check.

Transactions have finite duration. If a batch is too large for server limits, reduce its ID count and retry; the configured batch size is an upper bound, not a promise that every batch fits. A single unmaterializable document follows §12, not an infinite batch-size reduction loop.

### 7.3 Lease loss and runtime state

| Role/mode | Meaning |
| --- | --- |
| starting | Lifecycle setup or initial leadership decision incomplete. |
| standby | No current authority to read streams or mutate view state. |
| leader / refreshing | Has a valid tenure; full refresh in progress. |
| leader / active | Baseline complete; incremental processing permitted. |
| leader / retrying | Infrastructure recovery temporarily prevents readiness. |
| broken | Operator repair required; no processing/checkpointing. |

On loss: stop intake, increment all local epochs, cancel readers/fan-out/retries, abort or settle transactions, close cursors, discard volatile work, and become standby. Durable positions remain the replay authority. Callbacks carrying old epochs or fences have no authority to publish, restore work, or mutate state.

A leader selects refresh if `fullRefreshOnLeadership` is true, needsRefresh is true, refresh phase differs from none, or any position is uninitialized. Otherwise it opens every stream from its durable position. A position that cannot be resumed triggers full-view recovery (§11).

## 8. Runtime coordination, bounds, and scheduling

### 8.1 Required serialization

Each view has a writer coordinator. Only one materialization/checkpoint/refresh-transition transaction may be active for that view at a time, including transactions from different observed streams. Reads that enumerate IDs may run concurrently when their phase permits. MongoDB sessions are never used concurrently.

Refresh holds an exclusive **phase reservation**, preventing incremental writes during scanning/reconciliation. This need not be a mutex held for the entire refresh. Renewal, cancellation, and permitted refresh batches must continue. During catchingUp, allow the incremental writer to process the captured prefix; do not wait for that writer while holding a lock that prevents it from running.

Each stream has exactly one event handler, one pending source buffer or fan-out context, and at most one detached snapshot. Publication, snapshot detachment, epoch checking, and scheduling-state changes are atomic. No database operation or capacity wait holds the buffer's coordination lock. Waiting readers/writers must wake on capacity release, reset, leadership loss, and shutdown.

Implementations may use locks, actors, queues, or other mechanisms if these observable exclusion and wake-up rules hold.

### 8.2 Memory accounting

`maxBufferSize` bounds total resident work slots **per view and observed collection**, including pending IDs, detached snapshot IDs, and fan-out query batches/blocks. Deduplicate exact BSON identities within a buffer generation/block. Two entries for the same ID in different generations consume two slots: a later event must survive completion of an earlier snapshot.

`maxInFlightEvents` independently bounds raw events retained by the stream driver plus the event currently owned by the handler. The driver batch size cannot exceed this bound; do not fetch another batch while doing so could exceed it. At most one event is actively handled at a time. Prefetch is permitted within the bound, not parallel event publication.

A detached source snapshot retains its reserved slots until checkpoint acknowledgment, failure recovery, or epoch discard. Fan-out blocks release slots after durable block application even though their event token remains uncommitted. No unbounded global set of all fan-out IDs is permitted; duplicate recomputation is safe.

Full-refresh scan/reconciliation batches each hold at most `min(maxBufferSize, flushTransactionBatchSize)` IDs, with at most one such batch active per view. Refresh reader prefetch still counts against each stream's event limit. Database cursor batches count towards the applicable limit even before the application iterates them.

The bounds count items, not arbitrary constant-size objects. Implementations MUST also respect MongoDB BSON/message limits, avoid collecting a complete scan/aggregation result in memory, and document their maximum resident batch sizes. Finite configuration limits do not authorize unbounded retry queues, logs, metrics, or observer delivery queues.

### 8.3 Source buffer and snapshot semantics

For insert/update/replace/delete on the source, atomically publish the ID, latest event position, maximum causal timestamp, and scheduling times. An event whose ID is already in the pending generation updates the token/times without consuming another slot. If a new slot is unavailable, retain the event in the handler and wait.

Detaching a snapshot atomically moves the current pending generation into an immutable snapshot and creates a new empty pending generation. The snapshot contains IDs, last event position, required causal time, epoch, resume generation, expected revision, and fence. Events arriving later enter only the new generation, including events for the same ID.

On success, remove only the detached snapshot and release its slots. On a retryable failure, retain that snapshot ahead of newer pending work. It is not merged into or removed from the new generation. On reset/loss, discard both generations by changing the epoch. There is no restoration of work into a different epoch.

### 8.4 Scheduling formula

For a nonempty pending generation, let F be first publication time, L latest publication time, and C the completion time of the previous acknowledged checkpoint for that stream. Normal eligibility is:

```text
eligibleAt = max(C + throttleMs, min(L + debounceMs, F + maxWaitMs))
```

Before any successful checkpoint, omit the throttle term. For a lookup event, F and L initially equal the time its handler accepts it. Once its fan-out starts, all blocks proceed without a new debounce/throttle delay. Retry delays are applied separately under §12. Infrastructure backoff may delay eligibility.

Throttle takes precedence over maximum wait; maximum wait limits debounce extension, not contention, database latency, retries, or refresh duration. Flush selection must be fair among eligible streams. Shutdown drain and refresh catch-up barriers may bypass debounce/throttle, but not retry classification, fencing, or durability. Batch completion alone does not reset C; only a checkpoint does.

## 9. Change streams and bounded fan-out

### 9.1 Stream lifecycle and event policy

Open one collection change stream per distinct observed collection: source first, then lookup collections in configuration order with duplicates removed. Use the exact durable position: `resumeAfter` for an opaque token, `startAtOperationTime` for a timestamp. An uninitialized position requires full refresh. Use a stable pipeline/options set across reopen; record any implementation-specific filtering in the driver conformance documentation.

Use event `clusterTime` for causal processing, and `documentKey._id` for document identity. Do not parse resume tokens or use `fullDocument` as a materialization patch. Event delivery order defines prefix order; token lexical or timestamp-derived ordering is prohibited.

| Event | Action |
| --- | --- |
| Source insert/update/replace/delete with `_id` | Publish into the source buffer. |
| Lookup insert/update/replace/delete with `_id` | Run the bounded fan-out protocol. |
| Lookup change with `_id: null` | Complete as zero fan-out; null foreign IDs cannot participate in the projection. |
| Drop, rename, dropDatabase, invalidate | Mark broken with `ObservedNamespaceChanged`; do not checkpoint through this event. |
| Document mutation missing `documentKey._id` or `clusterTime` | Mark broken with `MalformedChangeEvent`. |
| Unknown/unhandled operation type | Mark broken with `UnsupportedChangeEvent`; do not silently checkpoint. |

DDL invalidation is terminal in this revision. No path stores its token for later `resumeAfter`; no `startAfter` recovery is required. Operator recovery rebuilds from current namespaces (§12.4).

An explicit reopen stops the old reader, changes its epoch, discards its volatile work, and starts from its last durable position. Prior applied but uncheckpointed work replays. A driver's transparent automatic resume is acceptable only while all application-owned work remains intact and ordered; it does not advance durable state. If that property cannot be established, use explicit reopen.

A driver `postBatchResumeToken` MAY be checkpointed without a document event only after every event preceding that position has been delivered and completed. Treat it as an ordered barrier after the consumed batch, never as proof that prefetched/unprocessed events were applied. Persist it as `resumeAfter` without parsing it. This optional optimization avoids unnecessary oplog expiration on idle streams; correctness must also hold using timestamp/event positions alone.

### 9.2 Fan-out relation

For a lookup collection event with foreign ID L, consider **every lookup definition referencing that collection**, even when the collection has only one stream. For non-null L, query source IDs matching the union:

```js
{ $or: [
    { [localFieldOfFirstDefinition]: { $eq: L } },
    { [localFieldOfNextDefinition]:  { $eq: L } }
] }
```

A single definition may omit `$or`. Use literal BSON L, simple collation, majority reads, and a causal lower bound at least the event's clusterTime. The `$eq` operand is data, not an injected filter document. Query semantics, including arrays and dotted paths, are MongoDB's semantics. Superset recomputation is acceptable; omission of a potentially affected source is not.

A source inserted, deleted, or changed into/out of this relation during enumeration is also covered by its own source stream. This does not excuse reading a state older than the event or skipping a stable matching document. Cursor failures require restarting enumeration; reaching an empty successful query result is distinct from failure.

### 9.3 Fan-out event state machine

| State | Required action | Position status |
| --- | --- | --- |
| accepted | Hold one event; ensure all preceding positions on this stream are checkpointed. Wait for scheduling/phase permission. | Event uncommitted. |
| enumerating | Read at most one bounded block of source IDs; retain query continuation only within this reader epoch. | Event uncommitted. |
| applying | Recompute/apply or dead-letter all IDs in that block via §10; release block slots after durable success. | Event uncommitted. |
| continuing | Request next bounded block only after capacity is available; repeat. | Event uncommitted. |
| exhausted | Cursor successfully exhausted and every block acknowledged, including zero-block case. | Event eligible for checkpoint. |
| checkpointing | Commit exactly this event's position via §10.2. | Complete only after durable acknowledgment. |

The handler MUST NOT accept the next stream event before the current fan-out checkpoint completes. Large fan-outs may interleave their transactions with other streams through the writer coordinator. There is no requirement to hold all IDs atomically with the event token.

On an infrastructure error after some blocks succeeded, keep the event uncommitted and retry enumeration from the beginning. Repeated application/dead-letter upsert is safe. Never checkpoint a failed partial enumeration or attempt to dead-letter an event whose affected IDs are unknown. On shutdown, accepted fan-out may continue source queries to finish its drain, but no new stream event may be accepted.

## 10. Materialization and checkpoint protocol

### 10.1 Applying an ID batch

Only an authorized phase/epoch may enter the writer coordinator. Capture the current fence and necessary causal lower bound. Use at most `flushTransactionBatchSize` IDs, reducing the batch when server limits require it.

Within a snapshot/majority transaction:

1. Execute the lease guard (§7.2).
2. Resolve each ID against current source state and build its projection (§5), with the required causal ordering (§2.2).
3. Replace/upsert existing-source output documents and delete absent-source outputs.
4. For every successfully applied source identity, mark all unresolved dead letters for that view and database-equivalent source ID resolved, across originating collections/error classes. Set resolvedAt using server time. Absence successfully reconciled by deletion also resolves earlier failures.
5. Update lease progress time. Commit and await majority acknowledgment.

Do not run operations concurrently inside one session/transaction. A document failure aborts the entire batch before the isolation procedure in §12.2. Dead-letter creation uses a separate successful guarded transaction after isolation; it cannot be appended to a transaction already aborted by an error.

An upsert may encounter an existing output whose `_id` has a different numeric BSON representation but is database-equivalent to the current source `_id`. If replacement would change the immutable `_id` representation, delete the old output and insert the current projection within this same transaction. Preserve the source's actual BSON value rather than coercing it to the old representation.

For a source snapshot, every batch must finish before checkpointing its token. For a lookup event, every enumerated block and successful enumeration exhaustion must finish first. Applied batches are intentionally visible before checkpoint and may be repeated after a crash.

### 10.2 Checkpoint transaction

For a completed prefix/barrier, generate one `commitId` and retain it across retries of this checkpoint. Under the writer coordinator, in one guarded transaction:

- Match resume record by view, collection, expected resume generation, expected revision, schema, and fingerprint.
- Set the completed prefix's position, increment revision, assign lastCommitId, and set updatedAt using server time.
- Update lease lastProgressAt.
- Require exactly one matched record, then commit with majority acknowledgment.

Only then release the snapshot, advance local expected revision, and update successful-checkpoint scheduling time. A prefix with no affected IDs follows this same transaction without projection work. No generic upsert or generation-zero insert is permitted here; initialization already created every record.

On a conditional mismatch, abort and reread durable state outside that transaction. If generation/fingerprint match and lastCommitId equals this attempt's commitId, the checkpoint already succeeded. Otherwise invalidate the local stream state and reopen from compatible durable state, or enter full refresh/broken recovery if required. Never overwrite a different revision with an older snapshot. Missing or malformed durable records are `StateMismatch`, not an invitation to recreate them.

### 10.3 Uncertain transaction outcomes

A `TransientTransactionError` retries the whole transaction after abort, retaining the same logical work. `UnknownTransactionCommitResult` retries commit for the same transaction according to the driver protocol; it is not a document error and does not increment poison counters.

While a transaction outcome is unresolved, do not allow a subsequent materialization transaction for that view to overtake it. A matching durable checkpoint commitId can establish checkpoint success. If the outcome cannot be resolved within the operation/retry budget, relinquish that tenure locally, stop its work, and use lease loss/reacquisition before replay. A new fence prevents a delayed old transaction from committing after takeover.

Process termination may leave a server-side transaction resolving; fencing and durable replay, rather than an assumption about client cleanup, provide safety.

## 11. Full refresh and history-loss recovery

### 11.1 Refresh model

A refresh is a recoverable sequence of bounded transactions, not one transaction over the whole collection. Output is visible during rebuilding. Readiness remains false until completion, but renewal and health reporting continue.

Recovery always restarts the entire refresh with a new boundary and new resume generations. Durable phases provide diagnosis and a restart signal; they are not scan-resumption checkpoints. A new leader preserves and inspects them before deciding what to do.

### 11.2 Sequential protocol

| Step | Operation and durable result | Behavior after interruption |
| --- | --- | --- |
| 1. Quiesce | Reserve the refresh phase; stop old readers and settle/abort incremental transactions. Increment local epochs and discard volatile pending work. | Before step 2, old durable positions still cover all uncommitted work. |
| 2. Prepare | In one guarded transaction, increment refreshGeneration, set needsRefresh true and phase preparing/boundary null; increment **all** resume generations, reset revision to zero, position to uninitialized, lastCommitId to null. | Any leader sees refresh required and starts again at step 1. |
| 3. Persist boundary | Obtain BSON operation time T from the acknowledged prepare transaction's session/response. In a guarded transaction, persist T in the lease and every resume position as `{kind: operationTime, value: T}`; set phase scanning. | Restart from a new prepare/boundary, not from a partial scan. |
| 4. Open streams | Open every observed stream with startAtOperationTime T. Stage delivered events within the raw-event bounds; do not fan out or apply them yet. Backpressure leaves additional history in MongoDB's oplog. | Reopening failure/history loss restarts the entire protocol. |
| 5. Scan | Enumerate current source IDs in bounded batches using majority reads causally at least T. Apply each batch through guarded current-state recomputation. | The phase remains scanning until enumeration is exhausted and all batches complete. |
| 6. Reconcile | Persist phase reconciling. Enumerate output IDs in bounded batches and recompute them transactionally: delete absent sources, replace existing sources, or record isolated document failures. | A later refresh repeats reconciliation safely. |
| 7. Catch up | Persist phase catchingUp. Freeze raw intake briefly and capture, per stream, the last event ordinal already delivered into the engine's bounded staging queue. Process and checkpoint through those finite cuts. | Unfinished work remains covered by the durable timestamp or later checkpoint. |
| 8. Complete | After every captured cut completes, use a guarded transaction to set phase none and needsRefresh false. Resume ordinary intake/processing on the **same streams**. | Acquisition may resume normally when policy permits. |

All phase transactions match the expected refreshGeneration in addition to the lease guard. Input/profile changes detected during refresh break the view. Each operation carries the required causal chain; T is an operation timestamp, not a wall-clock date or a timestamp extracted from a token. Do not attach a fictitious majority read concern to a `hello` command to manufacture a boundary.

Enumeration MUST not skip a document that remains present throughout its scan because unrelated fields change. An ascending `_id` index cursor with bounded batches under simple collation is a suitable implementation. A keyset alternative must use MongoDB's cross-type comparison order: an ordinary type-bracketed `{_id: {$gt: lastId}}` predicate can skip other BSON types and is not sufficient. Inserts/recreations behind the scan cursor and relation changes are covered by the streams opened at T. A failed scan query is never interpreted as successful exhaustion.

The catch-up cut is finite and local: it covers already delivered events, not all writes that may currently exist anywhere in the cluster. Prefetched driver events not yet delivered and subsequent writes remain ordinary backlog. This avoids requiring a continuously changing source to become idle before refresh can finish. A stream with cut zero already has a safe durable timestamp position; no invented event token is needed.

During steps 4–6, event handlers stage raw events only. During step 7, pause fetching beyond the captured cut, permit incremental application for that cut, and bypass scheduling delays. After step 8, unpause existing cursors. A full staging buffer pauses readers; it never blocks the source scan from finishing or authorizes unbounded memory.

A refresh that dead-letters an isolated source ID may complete with unresolved dead letters visible in health. Infrastructure, leadership, namespace, or state failures cannot be converted into successful refresh completion.

### 11.3 Failure and history loss

An unrecoverable resume/startAtOperationTime error caused by unavailable history requires §11.2 for the entire view. Do not reset just one token and then reopen at the current time. The atomic prepare transaction is the durable recovery marker and generation reset; a crash cannot leave a cleared position with no refresh requirement.

An explicit refresh returns success only after step 8. Exhausting an infrastructure retry round fails that call with `RefreshFailed`, preserves needsRefresh/phase, and schedules an automatic fresh attempt with backoff while leadership remains valid. A leadership loss ends the attempt immediately. Automatic refresh retries remain observable and interruptible.

If history expires faster than the scan/catch-up can run, the view may remain not-ready and retry. Report this condition and bounded backlog; do not claim convergence within an unconditional lease-TTL deadline or silently skip missing history.

## 12. Failure classification, retries, and dead letters

### 12.1 Classification by origin and error labels

Driver/server error labels take precedence over document attribution. Classify before deciding whether to isolate an ID.

| Context/class | Examples | Required outcome |
| --- | --- | --- |
| Infrastructure | Network timeout, HostUnreachable, PrimarySteppedDown, InterruptedDueToReplStateChange, ShutdownInProgress, server selection failure | Retry; never checkpoint unresolved work or dead-letter arbitrary IDs. |
| Transaction retry | TransientTransactionError, WriteConflict | Retry whole transaction; not a poison failure. |
| Unknown commit | UnknownTransactionCommitResult | Resolve/retry commit or lose tenure (§10.3). |
| History unavailable | ChangeStreamHistoryLost / documented equivalent history errors | Full-view refresh. |
| Authorization/configuration | AuthenticationFailed, Unauthorized, invalid namespace/query syntax, unsupported operation | Broken; no checkpoint advancement. |
| Durable state/profile | Missing internal record, incompatible index/collection, unexpected internal DuplicateKey, changed input UUID | Broken with stable reason. |
| Isolated document: `ProjectionTooLarge` | One final output exceeds supported BSON document size | Dead-letter that ID after isolation. |
| Isolated document: `UnknownDocument` | Reproducible single-ID data-dependent failure, after infrastructure/configuration causes have been excluded | Retry to poisonRetries, then dead-letter that ID. |
| Unclassified/unattributed | Error cannot be safely attributed to one source document | Retry as infrastructure; if diagnosed as unsupported behavior, mark broken. |

`InvalidBSON`/oversize errors must be classified by operation origin: malformed internal requests break the view; one oversized projected result is a document failure. `DuplicateKey` during the initialization race follows §6.5. A duplicate-key error caused by an unauthorized output index or state corruption is not a poison document.

Implementations MUST publish a mapping from driver/server codes and labels to these outcomes and test it without matching message text. Unknown error codes do not automatically authorize token advancement. Type preservation failures in the chosen driver are capability defects, not unsupported user BSON types to discard.

For infrastructure retries, attempt at most flushAttemptLimit times in one round. With retry number k starting at zero, delay is randomly sampled from `[0, min(retryMaxMs, retryMinMs * 2^k)]`, using saturating arithmetic and a monotonic timer. After an exhausted round, report mode retrying, wait retryMaxMs, and start another round; never abandon a prefix. Successful progress resets the round. Startup instead returns SetupFailed after an exhausted round; explicit refresh follows §11.3; shutdown is bounded by its deadline.

### 12.2 Isolating document failures

If a batch fails with a potentially document-specific error, first abort it. Retry smaller batches until a failing singleton is identified, or process the batch as singletons. Preserve each ID's causal bound and stream attribution. Successful singleton application is acknowledged normally; only the failing singleton increments a poison counter.

Known permanent document failures may be dead-lettered on their first isolated failure. UnknownDocument requires poisonRetries consecutive failures of the same episode without intervening success or a different error class. Infrastructure failures neither increment nor reset this document counter. Counters may be volatile: a crash can delay dead-lettering but cannot advance a token before the dead letter exists.

Once the policy permits dead-lettering, write the record in its own guarded majority transaction. Leave the previous output for that ID unchanged if one exists; an absent output remains absent. If the dead-letter write fails, the ID remains unresolved and its prefix cannot be checkpointed. Never dead-letter an incomplete fan-out query as if its unknown affected set had been handled.

### 12.3 Failure episode and resolution

The episode is lowercase SHA-256 of the UTF-8 bytes:

```text
v1|<viewName>|<originCollection>|<sourceIdCanonical>|<errorClass>
```

Names and error classes contain no `|`. `sourceIdCanonical` is lowercase hex of one BSON type byte followed by that type's BSON value body: no field name and no enclosing document. Preserve embedded-document key order, numeric representation, and binary subtype. JSON/EJSON serialization is not a substitute.

| Type | Type byte | Value body |
| --- | --- | --- |
| ObjectId | 07 | 12 bytes |
| String | 02 | Int32 little-endian UTF-8 byte length including NUL, bytes, NUL |
| Int32 | 10 | Four little-endian bytes |
| Int64 | 12 | Eight little-endian bytes |
| Double | 01 | Eight IEEE-754 little-endian bytes |
| Other valid ID | BSON specification type byte | BSON specification value body |

Upsert by `(viewName, collection, failureEpisode)`. On insertion set firstFailureAt. On every confirmed handling set lastFailureAt, resolved false, resolvedAt null, and `attempts = max(previous attempts, consecutive failures observed for this handling)`. Thus attempts is a maximum observed consecutive-failure count, not an exact historical execution count; replay must not inflate it by blindly incrementing. Repeated failure after earlier resolution reopens the same episode record.

Any successful materialization/deletion resolves matching unresolved records across streams and error classes (§10.1). Preserve the records for diagnosis. Retrying a resolved episode in later replay can reopen it if the source still fails; eventual successful processing resolves it again. Refresh also retries formerly dead-lettered source IDs. No automatic periodic sweep of all dead letters is required.

### 12.4 Broken-state persistence and operator recovery

Stop intake/checkpointing and mark local state broken immediately when classification requires it. If still authorized, persist broken true, a stable brokenReason, needsRefresh true, and holderReady false in a guarded transaction; then conditionally release the lease. If persistence fails, retain the local failure and stop processing. Shared state never overrides a known local safety failure.

Operator recovery is an explicit maintenance procedure, not `refreshFullView` on a broken view:

1. Stop all engine instances accessing the affected view and ensure no current lease holder remains; wait for unconfirmed leases to expire.
2. Repair configuration, source namespaces, permissions, indexes, or deployment profile as appropriate.
3. Using a documented maintenance transaction/tool, validate compatibility, preserve/increase fencing counters, update input UUIDs/fingerprints only for an intentional migration, clear broken state, set holder null/expired and needsRefresh true, and increment/reset all resume generations/positions consistently.
4. Restart normally; readiness requires a successful full refresh.

Implementations MUST document this procedure and provide the exact supported maintenance operations. They MUST NOT clear broken state merely because a process restarted or a different configuration arrived. No public endpoint or autonomous destructive migration is required by this specification.

## 13. Shutdown and resource ownership

Shutdown first sets lifecycle stopping and readiness false. Stop accepting new stream events, cancel/wake capacity waiters, and close or suspend raw intake. Driver-prefetched events not accepted by a handler may be discarded: they remain after the durable position for replay. Already accepted source prefixes and fan-out events are drain work. Keep lease renewal running while draining.

### 13.1 Normal stop

Until the monotonic drain deadline:

- Finish accepted prefixes, including the remainder of an accepted fan-out query, using normal fencing/causal/durability rules.
- Bypass debounce/throttle. Retry delays remain interruptible and may not exceed the remaining deadline.
- Allow an admitted refresh to finish if possible. Queued refresh calls fail with ShuttingDown.

On drain success or deadline/failure, stop renewal/acquisition/retry tasks, invalidate epochs, settle/cancel local operations, close owned cursors/sessions, and conditionally release owned leases. Resource cleanup has an additional allowance of at most `2 * max(operationTimeoutMs across configured views)` after the drain deadline. Adapters must enforce cancellation/timeouts so no task belonging to the stopped lifecycle remains running after stop returns. Cleanup attempts share this overall budget; errors are collected without skipping cleanup of other independent resources. Parallel cancellation/cleanup is allowed across independent resources.

If drain failed, return ShutdownFlushFailed, with cleanup errors attached if any. If drain succeeded but resource cleanup reported failures, return ShutdownCleanupFailed. In both cases all local tasks have stopped, the lifecycle is stopped, and durable positions/refresh state allow a later start. A failed release may leave a lease until natural expiry. Do not release another tenure's lease or close the caller's MongoDB client.

### 13.2 Forced stop and restart

`stop({force: true})` skips drain, discards volatile work, preserves durable positions/refresh markers, and performs the same bounded cleanup/release path. Skipping drain is not itself an error; cleanup errors still surface as ShutdownCleanupFailed. A second stop after completed shutdown is a no-op, not a retry of abandoned in-memory buffers.

After either normal or forced shutdown, a new start gets a new instance identifier and follows acquisition/replay/refresh rules. Pending server-side transaction outcomes remain fenced (§10.3). Returning success never means that abandoned prefixes were checkpointed.

## 14. Health and observability

### 14.1 Health snapshot

```text
Health {
  instanceId: string | null,
  live: boolean, ready: boolean, shuttingDown: boolean,
  lastStopError: public error code | null,
  views: [{
    viewName: string,
    role: "starting" | "leader" | "standby" | "broken",
    mode: "refreshing" | "active" | "retrying" | null,
    brokenReason: string | null,
    fence: integer | null,
    baselineEstablished: boolean,
    refreshGeneration: integer,
    refreshPhase: "none" | "preparing" | "scanning" | "reconciling" | "catchingUp",
    streamsOpen: integer, streamsExpected: integer,
    streams: [{ collection: string, resumeGeneration: integer,
                pendingIds: integer, inFlightEvents: integer, fanoutActive: boolean }],
    deadLetterCount: integer | null,
    unresolvedDeadLetterCount: integer | null,
    healthyHolder: boolean | null,
    observationFresh: boolean,
    stalled: boolean
  }]
}
```

`live` means lifecycle tasks have launched and have not all stopped; it is not a database availability claim. Counts and server observations are cached; refresh them at least once per renewal interval while running, subject to database availability. Null dead-letter counts mean not yet observed, not zero. `pendingIds` counts all reserved work slots, including detached snapshots. `streamsOpen` excludes closing/failed cursors.

`baselineEstablished` means a completed durable baseline is usable; it does not imply that this lifecycle executed the refresh or that all cluster writes are already materialized. Unresolved dead letters affect data completeness and are always exposed, but do not by themselves make the processing service not-ready.

### 14.2 Readiness and progress

Global ready is true only when live, not shutting down, and every view satisfies its role-specific readiness:

- Leader: current authority is confirmed, mode active, baseline established, all expected streams open, and no known stall/unsafe state. Refreshing/retrying leaders are not-ready.
- Standby: a fresh server-time observation confirms an unexpired, non-broken holder with holderReady true and healthyHolder true.
- Starting/broken: false.

Renewal updates lastHeartbeatAt independently of traffic. Acknowledged batches, checkpoint commits, completed fan-out query blocks, and refresh phase progress update lastProgressAt with server time. When runnable work first becomes expected after an idle/scheduled interval, initialize its progress observation window at that transition. Idle periods must not consume the next work item's stall budget.

Persist `workPending` as whether incomplete work is known. Persist `progressExpected` as whether work should currently advance, excluding deliberate debounce/throttle/backoff waits. A holder is considered stalled when progressExpected is true and no progress has occurred for `max(2 * lockRenewIntervalMs, 2 * operationTimeoutMs)`. Emit a stall metric and set holderReady false. This is a diagnostic threshold, not permission to steal a lease. A long-running batch may temporarily be reported stalled without being forcibly taken over.

A standby evaluates heartbeat/expiry/progress using server-time expressions. healthyHolder is true for an unexpired holder with a heartbeat within two renewal intervals and no observed stall; false for a known unhealthy holder; null when absent/unobserved. An idle leader with no expected work remains healthy even if its last materialization occurred hours ago.

Observe at least once per renewal interval. A transient observation failure may retain the previous result only within its freshness window: at most two renewal intervals since the last successful observation and never beyond the last server-observed remaining lease lifetime. Use monotonic elapsed time conservatively, accounting for request duration. Apply the same conservative expiry bound to a leader's cached authority for readiness. An expired/stale observation makes readiness false until refreshed; it never grants acquisition rights. Acquisition always uses the server conditional update.

### 14.3 Observer contract

The optional observer is a caller-provided nonblocking `tryEmit(structuredEvent)` sink. The caller must ensure it returns promptly; an implementation MUST NOT await arbitrary user I/O while holding correctness locks. Catch observer exceptions and continue processing. Optional buffering has a documented bound and drops observations rather than engine work when full. Observer delivery is best-effort, not part of checkpoint durability.

Emit stable events for lifecycle/role transitions, lease acquisition/loss, stream reopen, retry round exhaustion, namespace/state failures, refresh phase changes, fan-out completion, checkpoints, dead-letter creation/resolution, and shutdown results.

Required metric names are `pending_ids`, `in_flight_events`, `fanout_ids_total`, `checkpoint_total`, `retry_round_total`, `refresh_total`, `dead_letter_total`, `unresolved_dead_letters`, `stalled_holder`, and `over_capacity_catchup_total`. Their units are counts except stalled_holder, which is 0/1. The last metric increments when known incoming work requires capacity backpressure; it does not claim an exact server backlog measurement. Document counter reset behavior.

Labels are bounded to configured view/collection names and closed outcome/error classes. Raw IDs, tokens, messages, credentials, and document payloads are not metric labels. Operator logs may include bounded error codes/reasons and lifecycle identifiers, with no sensitive document contents.

## 15. Invariants

These are acceptance properties, not alternative algorithms:

1. A checkpoint never passes uncompleted work in its stream; incomplete fan-out enumeration is uncompleted work.
2. Output mutation, dead-letter mutation, and checkpoint/refresh transitions are fenced; only absent-state initialization has the explicit exception in §6.5.
3. No earlier tenure can commit after a newer acquisition commits. No new transaction is admitted by an expired lease.
4. Resume tokens are opaque BSON and are not ordered, parsed, or reconstructed.
5. Epoch/generation changes invalidate older work; no stale callback restores it.
6. Every current-source projection has exactly the configured shape, preserving BSON values and explicit null for missing selected paths.
7. Reads used to complete an event do not predate that event's causal lower bound.
8. Repeated application converges; later processing cannot regress the view to a snapshot preceding earlier completed processing.
9. Incremental writes do not overtake a refresh scan/reconciliation or an unresolved transaction outcome.
10. Every stream position is either uninitialized with refresh required, a durable timestamp boundary, or a completed opaque checkpoint.
11. Resident work, raw-event prefetch, scan batches, retries, and observer buffering remain bounded.
12. Shutdown returns with no local task from that lifecycle still running; the caller's database client remains usable.
13. No implementation substitutes a language's primitive equality or JSON serialization for the BSON contracts in §5.
14. The engine never silently clears broken state, migrates persisted schemas, or advances through an unsupported event.

## 16. Conformance scenarios and acceptance

### 16.1 Test notation and baseline fixtures

`I32(n)`, `I64(n)`, `F64(n)`, and `OID(hex)` below are typed logical BSON values, not required language constructors. Plain field-value integers in examples are I32 unless annotated. Compare root projection structure without imposing root key order; compare embedded BSON values according to §5.1.

Baseline configuration:

```text
viewName: orders_mv
source: { collection: orders, fields: [status, customerId, total] }
lookups:
  - { collection: customers, localField: customerId, as: customer,
      fields: [name, email] }
```

Source `{_id: I32(1), status: "new", customerId: I32(7)}` and lookup `{_id: I32(7), name: "Ada"}` produce:

```text
{ _id: I32(1), status: "new", customerId: I32(7), total: null,
  customer: { name: "Ada", email: null } }
```

Source customerId `[null, I32(7), I32(3)]` with lookup records `{_id:null,name:"Excluded"}`, `{_id:I32(3),name:"First"}`, and `{_id:I32(7),name:"Second"}` selects First. The source array remains unchanged in output. Replacing customerId with null, missing, or `[]` yields `{name:null,email:null}`.

### 16.2 Required scenario matrix

Each row is a required test obligation; implementations may split a row into multiple tests. Tests need assertions about the specified outcome, not just successful execution.

| ID | Given / trigger | Required observable result |
| --- | --- | --- |
| CFG-01 | One invalid configuration among valid views | InvalidConfig; zero database operations and no tasks. |
| CFG-02 | Valid syntax but unsupported topology/collation/shard key | Preflight failure; no writes or stream opens. |
| CFG-03 | Existing mismatched fingerprint/schema or missing resume record | ConfigMismatch/StateMismatch for the entire start; no processing. |
| CFG-04 | Reorder fields; change options; omit/null/empty/identity mapping | Equivalent normalized configurations have the same fingerprint. |
| CFG-05 | Reorder two distinct lookups; change a mapped field or localField | Fingerprint changes. |
| CFG-06 | Names containing `\|`, invalid Unicode, invalid paths, unknown option, boolean numeric option | InvalidConfig. |
| CFG-07 | Same leaf names under two different aliases; same lookup collection twice | Valid configuration; scoped collision rules and union fan-out apply. |
| IDX-01 | New database structures | Automatic `_id_` indexes accepted; exact secondary indexes created. |
| IDX-02 | Required index name/options conflict | IndexConflict; existing indexes unchanged. |
| INIT-01 | Concurrent compatible initializations | One complete initial state adopted; no partial record set or token overwrite. |
| INIT-02 | Concurrent incompatible initializations | One shape wins; the other fails compatibility, never processes against it. |
| BSON-01 | OID and identical-looking string | Distinct deduplication entries and no cross-type join. |
| BSON-02 | I32(1), I64(1), F64(1) across event/source representations | Raw keys differ; server-equivalent ID is still found, correctly projected, and never falsely deleted. |
| BSON-03 | Null source ID; embedded-document ID; binary/decimal/date selected values | IDs handled by presence, values preserved, driver object identity irrelevant. |
| PROJ-01 | Baseline fixture above | Exact configured shape, null for missing source/lookup fields. |
| PROJ-02 | Scalar/null/missing/empty-array/mixed-array localField | Correct single match or null fields; no scalar `$in` error and no null foreign match. |
| PROJ-03 | Multiple matching IDs in different insertion orders | Same minimum-ID match. |
| PROJ-04 | Dotted path `a.b` over `{a:[{b:7},{b:3}]}` | Native MongoDB traversal/join; mapped selected value preserves the resolved array. |
| PROJ-05 | A lookup alias equals an unselected source path used by another lookup | Both lookups read the original source; no alias overwrite changes the result. |
| PROJ-06 | Source deleted/recreated, including changed numeric ID representation | Current source wins; atomic output replacement preserves its actual `_id`. |
| FAN-01 | One lookup event affects zero/one/many sources | Checkpoint only after successful enumeration and all affected IDs complete. |
| FAN-02 | Fan-out exceeds maxBufferSize, including capacity 1 | Progress in bounded blocks; no deadlock, early checkpoint, or unbounded visited set. |
| FAN-03 | Lookup used as buyerId and sellerId | Union of both relations recomputed, including documents matching both. |
| FAN-04 | Query fails after some blocks; process crashes before event checkpoint | Durable token unchanged; enumeration/application safely replay. |
| FAN-05 | Source changes relation during lookup fan-out | Source stream plus lookup stream eventually converge after writes stop. |
| BUF-01 | Same ID updated again while its detached snapshot is processing | Later event remains in a different generation and is applied later. |
| BUF-02 | Pending+snapshot capacity exhausted; driver batch greater than one | Work-slot and raw-event limits both hold; wake-up on release/loss/stop. |
| SCHED-01 | Continuous events and throttle greater than maxWaitMs | Eligibility follows §8.4 exactly; no claim that maxWait overrides throttle. |
| CAUSAL-01 | Pause a replica/shard so current reads could lag a delivered event | No checkpoint from a read predating the event; retry until the causal bound is met. |
| CAUSAL-02 | Interleave source/lookup processing with session replacement | Later completed work never overwrites output using an older snapshot. |
| LEASE-01 | Two contenders acquire an expired/unowned lease | One post-image grants authority; fences increase. |
| LEASE-02 | Lease expires with no successor | New guard fails; stale holder cannot start another write transaction. |
| LEASE-03 | Suspend old transaction; let another holder acquire | Old transaction cannot commit after takeover. |
| LEASE-04 | Delayed old renewal/release/callback after reacquisition | New holder/fence and buffers remain unchanged. |
| TX-01 | Snapshot spans several batches; crash after an intermediate batch | Old token remains; replay repeats applied IDs safely. |
| TX-02 | Unknown commit response on batch/checkpoint | Commit resolution or tenure loss; no overtaking, poison classification, or stale overwrite. |
| TX-03 | Checkpoint retry sees its own commitId / different revision / missing record | Adopt proven success / invalidate and recover / StateMismatch respectively. |
| ERR-01 | Network/stepdown failures exceed flushAttemptLimit | Retry rounds continue without abandoned events or dead letters. |
| ERR-02 | Oversized projection among healthy IDs | Isolate ID; healthy IDs apply, failed ID dead-lettered before prefix checkpoint. |
| ERR-03 | Dead-letter persistence fails | Prefix remains uncommitted. |
| ERR-04 | Same episode with different message; replay; success from another stream | Stable episode, non-inflating attempts, cross-stream resolution. |
| REF-01 | First start with fullRefreshOnLeadership false and uninitialized positions | Mandatory full refresh. |
| REF-02 | Crash after every durable phase transition and between batch commits | Next leader restarts whole refresh; old generations cannot checkpoint. |
| REF-03 | Concurrent source/lookup writes during scan/reconciliation | Boundary streams eventually cover changes; no gap after completion. |
| REF-04 | No events during refresh; process restarts after completion | Persisted operationTime position is usable; no invented token or reopen-at-now gap. |
| REF-05 | Source keeps changing; staging buffer reaches capacity | Bounded memory, scan progresses, finite catch-up cut allows completion. |
| REF-06 | One stream loses history, including during refresh | Whole-view restart with all generations reset atomically. |
| REF-07 | Partial refresh marker present at acquisition | Marker preserved and full refresh required despite takeover option false. |
| REF-08 | Source/output contain IDs of multiple BSON types, including null | Full scan and reconciliation visit all identities across type boundaries. |
| DDL-01 | Source/lookup drop, rename, or invalidate | Broken, not-ready, no checkpoint through event; documented maintenance recovery. |
| HEALTH-01 | Idle leader renews for longer than stall threshold | Healthy and ready; standby remains ready with fresh holderReady observation. |
| HEALTH-02 | Runnable work stalls while renewal succeeds | Stall visible; readiness false; no forced lease acquisition. |
| HEALTH-03 | Standby observations fail repeatedly | Cached readiness expires conservatively; no indefinitely stale ready state. |
| STOP-01 | Idle/full-buffer/active-fan-out/refresh shutdown | Bounded stop, correct drain result, no local orphan tasks, client remains usable. |
| STOP-02 | Drain failure followed directly by start | New instanceId; replay/refresh from durable state without retrying old buffers. |
| STOP-03 | Forced stop with cleanup/release errors | Safe persisted state, bounded cleanup, correct error reporting, natural lease expiry. |
| LIFE-01 | Concurrent starts/stops/refresh requests | Transitions and admission errors match §3. |
| OBS-01 | Observer throws or bounded observation queue is full | Processing/checkpoint correctness unchanged. |
| DEPLOY-01 | Replica-set primary stepdown and supported rolling patch upgrade | Safe retries and eventual convergence; no unconditional TTL performance promise. |
| DEPLOY-02 | Supported sharded inputs through mongos | Transactional lookups, causal reads, uniqueness assumptions, and fencing all verified. |

### 16.3 Acceptance evidence

Acceptance requires unit/contract tests for normalization, canonical bytes, BSON keys, scheduling, and classification; and integration tests against real MongoDB replica-set and supported sharded deployments. Run against the minimum supported family and every additional claimed supported family. Mocks alone cannot prove fencing, transaction conflicts, collation, or resume behavior.

Use failure injection and synchronization barriers to exercise the specified race/crash points. Internal test seams may inject clocks, scheduling, failures, and crash barriers; they are not production API options. A test report MUST map scenario IDs to tests, identify tested server/driver versions, and disclose skipped environments. All required scenarios must pass before claiming full conformance.

The implementation deliverable also includes the driver capability mapping, supported-release manifest, maintenance/recovery procedure, resource bounds, and error-code mapping. Public documentation must explain eventual consistency, non-atomic refresh visibility, dead-letter exceptions, and output collection ownership.

## 17. Implementation freedom and planning boundary

Language, runtime, synchronous/asynchronous interface style, internal module boundaries, concurrency primitives, packaging, and build/test tools are implementation choices. They must preserve the protocol and externally observable results above. Optimizations may combine transactions/checkpoints or query batches only when all causal, prefix, generation, and memory invariants remain true.

A useful implementation sequence is: configuration/BSON fixtures; read-only deployment validation and state initialization; lease guard and transaction behavior; bounded buffers and checkpointing; projection and fan-out; refresh; errors/dead letters; lifecycle/health/maintenance; integration fault scenarios. This sequence is advisory and does not prescribe tickets or repository architecture.

Before ticket planning, the next design discussion should review the binding scope decisions in §1.2 and deployment restrictions in §2.1, choose the implementation language/driver and test infrastructure, and agree on acceptance evidence and performance workloads. These are planning topics, not unresolved branches in the normative protocol. Any change to a binding decision updates this document before dependent tickets are finalized.

## 18. MongoDB reference points

These sources explain database capabilities used by the contract; they do not introduce additional product scope. Verify driver mapping against the supported server family rather than copying an unrelated language example.

- [Index management: fixed `_id_` index name](https://specifications.readthedocs.io/en/latest/index-management/index-management/#index-name-generation).
- [MongoDB 8.0 `$lookup`: native equality join and sharded transaction support](https://www.mongodb.com/docs/v8.0/reference/operator/aggregation/lookup/).
- [BSON comparison and numeric equivalence](https://www.mongodb.com/docs/manual/reference/bson-type-comparison-order/).
- [Read concerns and causal sessions](https://www.mongodb.com/docs/manual/reference/read-concern/).
- [Transaction retry and unknown commit outcomes](https://github.com/mongodb/specifications/blob/master/source/transactions/transactions.md).
- [Change streams, position types, and invalidation](https://www.mongodb.com/docs/manual/changestreams/).
- [Driver change-stream delivery and checkpoint tokens](https://github.com/mongodb/specifications/blob/master/source/change-streams/change-streams.md).
- [BSON binary grammar](https://bsonspec.org/spec.html).

## Appendix A. Canonical fingerprint fixtures

Each fenced JSON payload below is the exact canonical input: UTF-8, without a trailing newline or BOM. The hexadecimal SHA-256 is normative. Input configurations can present fields/maps in any order and normalize to these bytes. The Unicode fixture contains literal non-ASCII scalar values; do not replace them with JSON escapes in canonical output.

### A.1 Baseline

```json
{"fpVersion":2,"lookups":[{"as":"customer","collection":"customers","fieldMapping":null,"fields":["email","name"],"localField":"customerId"}],"source":{"collection":"orders","fieldMapping":null,"fields":["customerId","status","total"]},"viewName":"orders_mv"}
```

SHA-256: `7fe4a1cbe54242514a586cb6678cafcc421d8869520e3a465793454b3b63b393`.

### A.2 Unicode scalar ordering

The field names are U+E000 and U+10000, in that order. Both are mapped to valid output names. This fixture distinguishes Unicode scalar ordering from UTF-16 code-unit ordering and distinguishes literal UTF-8 from optional ASCII-only JSON escaping.

```json
{"fpVersion":2,"lookups":[],"source":{"collection":"café","fieldMapping":{"":"bmp","𐀀":"astral"},"fields":["","𐀀"]},"viewName":"unicode_mv"}
```

SHA-256: `9f1365e7fd3cafe8600e00f192122ea453be8f73ab02cc9d3e9d6c9da3864d33`.

### A.3 Required escaping and literal slash

The selected source field contains an actual tab in its logical name; canonical JSON represents it as `\t`. Its mapped output name is `tab`. Slash in the collection name is emitted literally.

```json
{"fpVersion":2,"lookups":[],"source":{"collection":"slash/name","fieldMapping":{"a\tb":"tab"},"fields":["a\tb"]},"viewName":"escape_mv"}
```

SHA-256: `29a5511241dddc63a87b7e6ffe347301ef04dbe72e61ca5b5331e962fa55e17f`.

In addition to these digests, tests MUST check quote/backslash/control escaping, literal U+2028/U+2029, invalid-surrogate rejection, missing/null/empty/identity mapping equivalence, and stable lookup ordering.

## Appendix B. Failure-episode fixtures

All rows use viewName `orders_mv`, originCollection `orders`, and errorClass `UnknownDocument`. Hash `v1|orders_mv|orders|<canonical>|UnknownDocument` as UTF-8 with no newline. The canonical column includes the BSON type byte.

| Source ID | Canonical hex | Episode SHA-256 |
| --- | --- | --- |
| OID(000000000000000000000001) | `07000000000000000000000001` | `415734d5f36db385e74054d72a5fc327eabcfbf6a1efe20d3bb8e5c498d7c1c6` |
| I32(1) | `1001000000` | `711854b7fdbd49e439a7306497f3b2ab05c253183a68b3558dbd87151ab72322` |
| I64(1) | `120100000000000000` | `d12b9391b26bafc75ae13c62822d2f510f2db22580745ff66030d71b8624e522` |
| String "1" | `02020000003100` | `4785d2c623a4e355140005617ffb8eac9c0b1f6e460bd31154aad0e2cf55b4b2` |
| Null | `0a` | `777ca3d5f72de447ce8ed93735e0a55de58f9de81938705a7a65da53abdba84f` |

These fixtures deliberately distinguish raw BSON identity from MongoDB numeric query equality. Changing this encoding requires a new episode version prefix. Changing the error-class vocabulary requires reviewing compatibility and conformance fixtures.
