# Note operative

## Normattiva

- `dataCreazione` può avanzare ogni giorno anche quando i byte dello ZIP restano identici.
- L’endpoint di download risponde 405 a HEAD. Per ispezionare un archivio usa
  una GET con `Range: bytes=0-0`. La risposta 206 riporta ETag e dimensione totale.
- Il codice redazionale `047U0001` compare sia sulla Costituzione sia sulla
  legge costituzionale 1/1947.
- Due richieste alla pagina dello stesso atto possono restituire elenchi di
  articoli diversi. Tienine conto quando riproduci una lacuna della fonte.
- Nei pacchetti originali il nome del membro può discordare dai metadati XML.

## Ambiente

- `../italia-corpus/` contiene l’output generato. Correggi qui la pipeline
  quando un atto pubblicato contiene un errore di conversione.
- In produzione la destinazione è `casungo/italia-corpus`.
  `ahmeabd/italia-corpus` appartiene al progetto originario.
- Il container usa UID e GID 1000. Prepara i volumi con questi permessi.
- Dopo una nuova build, `docker compose up -d` ricrea il servizio con la nuova
  immagine. `docker compose restart` riavvia il container esistente.
