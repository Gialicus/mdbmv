# Proposta di avvio — implementazione Go

Stato: bozza da approvare. Nessun ticket pubblicato e nessun codice implementato.
Contratto autorevole: [spec.md](spec.md), revisione 2. Il piano non modifica il contratto.

## Configurazione proposta

- Tracker: Markdown locale, un file per ticket in `.scratch/mdbmv/issues/`, numerato in ordine di dipendenza.
- La specifica resta in `spec.md`; i ticket la referenziano senza duplicarla.
- Etichette di triage standard: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`.
- Documentazione di dominio single-context: `GLOSSARY.md` e `docs/adr/`, creati quando necessari.
- File di istruzioni proposto: `AGENTS.md`, poiché non esistono né questo né `CLAUDE.md`.
- Inizializzazione Git e branch di integrazione `implement/mdbmv-go` prima del lavoro sui ticket.
- Go e driver ufficiale MongoDB Go v2; versione esatta da verificare e fissare nel modulo prima del primo ticket. Allowlist iniziale del server: sola famiglia 8.0.
- Test unitari con `testing`; integrazione su MongoDB 8.0 reale, replica set e cluster sharded via mongos. Fixture e barriere di failure injection devono essere riproducibili. Gli ambienti non disponibili vengono dichiarati non verificati.
- Implementazione test-first per ticket; revisione finale Standards + Spec. Nessuna dichiarazione di conformità completa prima del superamento di tutti gli scenari §16.

## Bozza delle istruzioni e dei documenti di setup

### `AGENTS.md`

```markdown
## Agent skills

### Issue tracker

Ticket Markdown locali in `.scratch/mdbmv/issues/`. Prima di leggere, pubblicare o chiudere ticket, consultare `docs/agents/issue-tracker.md`.

### Triage labels

Vocabolario standard. Prima del triage, consultare `docs/agents/triage-labels.md`.

### Domain docs

Layout single-context. Prima di esplorare il dominio o modificare decisioni, consultare `docs/agents/domain.md`.
```

### `docs/agents/issue-tracker.md`

Ticket locali in `.scratch/mdbmv/issues/<NN>-<slug>.md`, uno per file, numerati con i blocchi prima dei dipendenti. Specifica autorevole: `spec.md` alla radice. Ogni ticket contiene comportamento da costruire, criteri di accettazione, `Blocked by` e `Status`. I nuovi ticket approvati usano `ready-for-agent`; il lavoro in corso usa `claimed`; il completamento verificato usa `resolved`, con evidenze di test e commit. I commenti si aggiungono sotto `## Comments`. Un ticket si può iniziare solo quando tutti i blocchi sono risolti. La mancanza di un ambiente di integrazione va registrata e non equivale a test passato.

### `docs/agents/triage-labels.md`

Le cinque etichette coincidono con i ruoli delle skill: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`. I ticket derivati dalla specifica sono già pronti e non richiedono triage. `claimed` e `resolved` rappresentano l'esecuzione locale.

### `docs/agents/domain.md`

Prima dell'esplorazione, leggere `GLOSSARY.md`, se presente, e gli ADR pertinenti in `docs/adr/`. Usare i termini del glossario. Segnalare conflitti con gli ADR. I documenti assenti non bloccano il lavoro e si creano quando vengono effettivamente risolti termini o decisioni.

## Ticket proposti

Ogni ticket verrà pubblicato separatamente dopo l'approvazione. I riferimenti agli scenari indicano gli obblighi principali; il report finale deve coprire ogni riga della matrice §16.2.

1. **Validare una configurazione prima di accedere al database**
   - Bloccato da: nessuno.
   - Risultato: API Go di validazione e normalizzazione, errori stabili e fingerprint canonico; configurazioni invalide non effettuano operazioni DB.
   - Accettazione: §4 e appendice A; CFG-01, CFG-04..07; copia degli input, opzioni e Unicode rigorosi.

2. **Avviare il setup su un deployment compatibile**
   - Bloccato da: 01.
   - Risultato: preflight di tutti i namespace prima delle scritture, inizializzazione atomica e adozione sicura dello stato concorrente; nessun task operativo prima del completamento.
   - Accettazione: §2 e §6; CFG-02..03, IDX-01..02, INIT-01..02; manifest compatibilità e mapping capacità driver verificati.

3. **Materializzare documenti sotto leadership esclusiva**
   - Bloccato da: 02.
   - Risultato: acquisizione, rinnovo e perdita del lease; proiezione e cancellazione transazionali protette da fence, con identità BSON lossless e catena causale.
   - Accettazione: §5, §7 e §10.1; BSON-01..03, PROJ-01..06, LEASE-01..04, CAUSAL-02. Un vecchio leader non può completare scritture dopo un takeover.

4. **Applicare notifiche della sorgente e riprendere senza perdere prefissi**
   - Bloccato da: 03.
   - Risultato: change stream sorgente con buffer limitato, generazioni e scheduling; checkpoint solo dopo il completamento del prefisso; gestione degli esiti di commit incerti.
   - Accettazione: §8..10; BUF-01..02, SCHED-01, TX-01..03, CAUSAL-01, ERR-01. Test con capacità minima e crash tra batch.

5. **Propagare modifiche lookup con fan-out limitato**
   - Bloccato da: 04.
   - Risultato: stream delle lookup e unione delle relazioni per alias ripetuti; enumerazione a blocchi e replay sicuro senza checkpoint anticipati.
   - Accettazione: §9; FAN-01..05, incluse capacità 1, query interrotta e modifica concorrente della relazione.

6. **Costruire e recuperare una baseline completa**
   - Bloccato da: 05.
   - Risultato: primo avvio, refresh esplicito, takeover e perdita di history eseguono il protocollo completo di scan, riconciliazione e catch-up.
   - Accettazione: §11; REF-01..08, anche stream inattivi, staging pieno e crash a ogni transizione durevole. Il refresh resta visibile in modo non atomico.

7. **Isolare documenti falliti e rendere durevole lo stato broken**
   - Bloccato da: 06.
   - Risultato: errori infrastrutturali ritentati; errori documentali isolati e dead-lettered prima del checkpoint; successo risolve gli episodi tra stream; DDL pericoloso ferma la view.
   - Accettazione: §12 e appendice B; ERR-01..04, DDL-01; tentativi non gonfiati dal replay e procedura di riparazione esplicita.

8. **Gestire lifecycle, health e arresto concorrenti**
   - Bloccato da: 07.
   - Risultato: API start/stop/refresh/health completa, osservazioni cached e freschezza conservativa, shutdown con drain o forzato e nessun task orfano; client preso in prestito resta utilizzabile.
   - Accettazione: §3, §13..14; LIFE-01, STOP-01..03, HEALTH-01..03, OBS-01; timeout finiti e ordine degli errori di ammissione.

9. **Dimostrare la conformità sui deployment supportati**
   - Bloccato da: 08.
   - Risultato: harness riproducibile di replica set e sharding, prove di stepdown/rolling patch e failure injection; documentazione pubblica e report scenario → test → ambiente/versione → risultato.
   - Accettazione: DEPLOY-01..02 e ogni scenario §16.2 superato; mapping driver, manifest release, limiti di risorse, errori e operazioni di manutenzione documentati; revisione finale Standards + Spec completata.

## Conferma richiesta

Il tracker locale è già approvato. Restano da confermare le etichette standard, la creazione di `AGENTS.md` e questa granularità/dipendenze dei ticket. La preferenza proposta è approvare tutti e tre. È possibile chiedere di dividere, unire o riordinare ticket prima della pubblicazione.
