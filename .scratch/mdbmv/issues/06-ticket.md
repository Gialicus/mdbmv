# 06: Costruire e recuperare una baseline completa

**Status:** claimed

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 05.

**What to build:** primo avvio, refresh esplicito, takeover e perdita di history eseguono il protocollo completo di scan, riconciliazione e catch-up.

**Acceptance criteria:**

- [ ] §11; REF-01..08, anche stream inattivi, staging pieno e crash a ogni transizione durevole. Il refresh resta visibile in modo non atomico.

## Comments

2026-10-31: user confirmed public TDD seams `Tenure.Run(ctx)` and
`Tenure.Refresh(ctx)`, with real MongoDB output, durable-state and interruption
assertions. Baseline `033a064`. Implementation and acceptance verification in progress.
