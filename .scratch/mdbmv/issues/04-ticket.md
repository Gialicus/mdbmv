# 04: Applicare notifiche della sorgente e riprendere senza perdere prefissi

**Status:** ready-for-agent

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 03.

**What to build:** change stream sorgente con buffer limitato, generazioni e scheduling; checkpoint solo dopo il completamento del prefisso; gestione degli esiti di commit incerti.

**Acceptance criteria:**

- [ ] §8..10; BUF-01..02, SCHED-01, TX-01..03, CAUSAL-01, ERR-01. Test con capacità minima e crash tra batch.
