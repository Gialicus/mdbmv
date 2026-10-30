# 04: Applicare notifiche della sorgente e riprendere senza perdere prefissi

**Status:** claimed

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 03.

**What to build:** change stream sorgente con buffer limitato, generazioni e scheduling; checkpoint solo dopo il completamento del prefisso; gestione degli esiti di commit incerti.

**Acceptance criteria:**

- [ ] §8..10; BUF-01..02, SCHED-01, TX-01..03, CAUSAL-01, ERR-01. Test con capacità minima e crash tra batch.

## Comments

2026-10-30: user confirmed the per-tenure source-processing test seam, including
real MongoDB output/checkpoint assertions and internal scheduling/failure barriers.
Baseline: `0df7325`. Implementation uses test-first slices; fan-out, baseline
construction and complete lifecycle remain tickets 05, 06 and 08.
