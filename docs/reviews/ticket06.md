# Ticket 06 review

Baseline: `033a064`; implementation: `46e4f92`; safety corrections:
`49ca9ed`, `9530d22`, `3d02f20`. Independent Standards and Spec agents reviewed
the complete baseline diff and rechecked the corrections.

## Standards

**0 documented-standard violations; 0 outstanding material judgment findings.**
The initial duplicated scan-suspension code is consolidated into
`refreshScanBarrier`, shared by the concurrent-request, cancellation, retry and
catch-up fault tests. Public test boundaries are the user-confirmed
`Tenure.Run(ctx)` and `Tenure.Refresh(ctx)`, with real MongoDB output/durable-state
assertions and command-monitor/failpoint barriers.

## Spec

**0 outstanding findings.** Review corrections ensure that a refresh request
cannot discard a terminal failure from a retiring epoch. A shared failure
precedence rule retains terminal safety errors ahead of infrastructure errors
and cancellation, and history loss ahead of reopening expired positions. The
processing reservation remains held until sticky classification/persistence has
finished. Cancellation cannot erase a known terminal error, including when it
races admission to counter-failure persistence.

Real MongoDB regressions first reproduced the discarded Unauthorized response
across refresh admission, an unattributed scan error hiding a concurrent reader
failure, and caller cancellation losing the terminal result. All pass after the
corrections; cancellation also verifies that the writer refuses reacquisition
from locally retained broken state even if persistence was canceled.

The reviewed §11 behavior includes atomic all-stream generation reset, the
acknowledged prepare session's operation-time boundary, bounded ascending scans
across BSON types, staging at capacity one, finite catch-up cuts and continuation
on the same cursors. Interrupted phases restart the whole refresh; history loss
from any stream restarts the entire view. Explicit infrastructure retry rounds
fail the admitted call when exhausted and schedule automatic recovery.

## Evidence limits

The full-suite record is in [conformance](../conformance.md). Crash scenarios
cancel/join workers after acknowledged commits and acquire a fresh tenure;
these are volatile-state-loss tests, not OS process termination. Graceful idle
and takeover tests release through the writer coordinator before canceling: a
visible durable marker alone can precede the local commit acknowledgment, so
canceling at that instant may correctly revoke authority for uncertainty.

Singleton document isolation/dead-letter creation remains ticket 07; full
lifecycle, health/metrics, shutdown admission and automatic lease renewal remain
ticket 08; elections and rolling upgrades remain ticket 09. None is claimed as
complete by this review.
