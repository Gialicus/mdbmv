# 09: Dimostrare la conformità sui deployment supportati

**Status:** claimed

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 08.

**What to build:** harness riproducibile di replica set e sharding, prove di stepdown/rolling patch e failure injection; documentazione pubblica e report scenario → test → ambiente/versione → risultato.

**Acceptance criteria:**

- [ ] DEPLOY-01..02 e ogni scenario §16.2 superato; mapping driver, manifest release, limiti di risorse, errori e operazioni di manutenzione documentati; revisione finale Standards + Spec completata.

## Comments

2026-10-31: selected after resolved ticket 08; implementation baseline `c655647`.
Building reproducible election/rolling-patch fixtures and deployment evidence.
Acceptance remains open until all required real-server scenarios pass.
