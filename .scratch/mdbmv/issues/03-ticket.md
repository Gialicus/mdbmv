# 03: Materializzare documenti sotto leadership esclusiva

**Status:** ready-for-agent

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 02.

**What to build:** acquisizione, rinnovo e perdita del lease; proiezione e cancellazione transazionali protette da fence, con identità BSON lossless e catena causale.

**Acceptance criteria:**

- [ ] §5, §7 e §10.1; BSON-01..03, PROJ-01..06, LEASE-01..04, CAUSAL-02. Un vecchio leader non può completare scritture dopo un takeover.
