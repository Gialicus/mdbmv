# Ticket 03 review

Scope: fenced lease operations, causal session chain, lossless BSON and
transactional current-state projection, specification revision 2, §§2.2, 5, 7,
10.1 and acquisition compatibility checks in §6.5.
Baseline: `7428dc8`; initial candidate: `c2adfbe`; corrections: `7ab809c`.
Diff command: `git diff 7428dc8...HEAD`. Standards and Spec ran in independent
review agents, followed by independent reviews of the corrections. Reviewers
performed read-only inspection and did not share the running integration suite.

The user confirmed the manually driven `Writer` / `Tenure` public test boundary.
Automatic lifecycle/epochs/reader scheduling, checkpoints, refresh, and document
isolation/dead-letter creation remain with tickets 04–08. The implementation
makes no full-engine conformance claim.

## Standards

Sources: `AGENTS.md`, `docs/agents/issue-tracker.md`,
`docs/agents/domain.md`, plus the code-review skill's smell baseline.
No documented-standard violations were found. Two maintainability judgments
were resolved:

1. Acquisition and exhausted-fence handling duplicated the full eligibility
   predicate. Both now share `acquisitionFilter`, adding only their fence bound.
2. The uncertain-commit fixture configured a command error before replacing it
   with a write-concern error. The helper now accepts the actual fault data and
   configures it once, with shared bounded cleanup.

Follow-up: **0 outstanding findings**. The shared guarded transaction runner
serves materialization and safety-failure persistence without duplicating
session transfer, causal ordering or commit resolution.

## Spec

Two findings were reproduced with failing public writer tests and resolved:

1. **P1, §6.5:** detecting a changed input UUID through an existing writer did not
   revoke its previously issued tenure. The writer now retains a sticky local
   safety failure, rejects output/renewal/acquisition, and attempts guarded
   persistence of broken/needsRefresh/holderReady plus conditional owned release.
   A contender cannot modify another holder. Regression tests cover both confirmed
   broken persistence and injected persistence failure; shared state never
   restores known-unsafe local authority.
2. **P2, §5.3/BSON-03:** `localField: "_id.customer"` projected both `_id` and its
   descendant, causing a MongoDB path collision. The local projection now selects
   the path without an overlapping ancestor. A real-server regression preserves
   the complete embedded source ID and materializes the expected foreign match.

Follow-up: **0 outstanding findings**, with no unrelated scope expansion.
Guard-first execution, causal session transfer, bounded commit resolution and
revocation after unresolved outcomes remain intact after the corrections.

Initial: Standards **0 violations / 2 judgments** (largest: duplicated lease
eligibility); Spec **2 findings** (worst: P1 stale authority after known mismatch).
Final: **Standards 0 outstanding; Spec 0 outstanding**.
