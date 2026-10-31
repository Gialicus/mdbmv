# 08: Gestire lifecycle, health e arresto concorrenti

**Status:** claimed

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 07.

**What to build:** API start/stop/refresh/health completa, osservazioni cached e freschezza conservativa, shutdown con drain o forzato e nessun task orfano; client preso in prestito resta utilizzabile.

**Acceptance criteria:**

- [ ] §3, §13..14; LIFE-01, STOP-01..03, HEALTH-01..03, OBS-01; timeout finiti e ordine degli errori di ammissione.


## Comments

2026-10-31: user confirmed public TDD boundaries Engine.Start/Stop/
RefreshFullView/Health and observer, real MongoDB assertions and concurrency/fault
barriers. Implementation baseline `63ad390` on `implement/mdbmv-go`.
Implementation, acceptance evidence and independent review are in progress.
