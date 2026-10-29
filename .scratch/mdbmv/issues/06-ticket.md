# 06: Costruire e recuperare una baseline completa

**Status:** ready-for-agent

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 05.

**What to build:** primo avvio, refresh esplicito, takeover e perdita di history eseguono il protocollo completo di scan, riconciliazione e catch-up.

**Acceptance criteria:**

- [ ] §11; REF-01..08, anche stream inattivi, staging pieno e crash a ogni transizione durevole. Il refresh resta visibile in modo non atomico.
