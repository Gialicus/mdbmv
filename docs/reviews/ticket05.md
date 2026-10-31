# Ticket 05 draft review

Baseline: `245832e`; initial draft: `9064358`. Two independent review agents.

## Standards

0 documented-standard violations. Two judgment findings: duplicate change-stream
opening logic and source-specific names on shared checkpoint machinery.
Both addressed by shared `openStream` and stream terminology. Public resource
bounds and draft limits documented in `docs/source.md`.

## Spec

3 findings: shared startup notifications could allow streams to open out of order
after reopen; incomplete FAN-01..05 tests; missing public resource-bound docs.
The startup path now uses a distinct notification channel per worker. Resource
bounds are documented. Integration coverage/execution remains unresolved.

## Validation limits

The first integration test compiles. No MongoDB acceptance is claimed: Docker
socket denied, explicit local MongoDB Ping denied by sandbox. Remaining slices:
zero/one/many matches with early-checkpoint barriers; capacity bounds; alias union
including overlap; failure after successful blocks and crash/replay; source
relation mutation during enumeration and convergence. Ticket remains claimed.
