# 07: Isolare documenti falliti e rendere durevole lo stato broken

**Status:** ready-for-agent

**Contract:** [spec.md](../../../../spec.md), revision 2.

**Blocked by:** 06.

**What to build:** errori infrastrutturali ritentati; errori documentali isolati e dead-lettered prima del checkpoint; successo risolve gli episodi tra stream; DDL pericoloso ferma la view.

**Acceptance criteria:**

- [ ] §12 e appendice B; ERR-01..04, DDL-01; tentativi non gonfiati dal replay e procedura di riparazione esplicita.
