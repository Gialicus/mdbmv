# Ticket 02 review

Scope: database setup, specification revision 2, §§2 and 6 and scenarios
CFG-02/03, IDX-01/02, INIT-01/02. Baseline: `5d482f4`; implementation candidate:
`4b8db10`. Command: `git diff 5d482f4...4b8db10`. Follow-up reviewers inspected
the corrective working-tree diff and newly added schema file. Standards and
Spec ran in independent review agents; neither ran integration tests while the
fixture suite was active.

## Standards

Sources: `AGENTS.md`, `docs/agents/issue-tracker.md`,
`docs/agents/domain.md`, plus the code-review skill's smell baseline.
No documented-standard violations were found. Three maintainability judgments
were reported and resolved:

1. Duplicate owned-namespace enumeration could separate permission checks from
   created collections. Both now use `ownedCollections`.
2. A negative fixture's expected error was derived from its TCP port. It now
   reads the actual server version.
3. Record validation and transaction persistence shared a file. Pure validators
   now live in `setup_schema.go`.

Follow-up: **0 outstanding findings**.

## Spec

Three correctness/compatibility findings were reported and resolved:

1. Index checking rejected every same-key alias. §6.4 only rejects aliases that
   prevent required index creation. A non-unique index can now coexist with the
   required unique index; real-server coverage preserves both.
2. Collection checking rejected harmless explicit validation defaults and all
   declared encryption. §2.1 excludes incompatible options and encrypted join
   fields. Empty/default validation metadata is now accepted; encryption paths
   are checked against all source local fields and input identity fields, with
   ancestor/descendant overlap handled. Unrelated encrypted input fields pass.
3. State validation accepted impossible uninitialized revision/commit pairs and
   preparing phases with a timestamp boundary. §6.2 and §11.2 require zero/null
   and preparing/null respectively. New corruption cases are rejected before
   writes.

The reviewer also found a unique-index test whose TTL option masked the unique
case. TTL and unique-only fixtures now independently exercise those restrictions.

Follow-up: **0 unresolved findings**; no unrelated scope expansion identified.

Initial findings: Standards 0 hard violations / 3 judgments (largest: duplicated
namespace enumeration); Spec 3 (largest: rejecting compatible indexes).
Final: **Standards 0 outstanding; Spec 0 outstanding**.
