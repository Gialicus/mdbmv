# 08: Gestire lifecycle, health e arresto concorrenti

**Status:** ready-for-agent

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 07.

**What to build:** API start/stop/refresh/health completa, osservazioni cached e freschezza conservativa, shutdown con drain o forzato e nessun task orfano; client preso in prestito resta utilizzabile.

**Acceptance criteria:**

- [ ] §3, §13..14; LIFE-01, STOP-01..03, HEALTH-01..03, OBS-01; timeout finiti e ordine degli errori di ammissione.
