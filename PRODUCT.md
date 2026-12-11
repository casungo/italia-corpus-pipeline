# italia-corpus-script

Aggiornato il 2026-12-11.

Italia Corpus produce snapshot riproducibili della legislazione italiana per manutentori
e utilizzatori del dataset. La pipeline Python 3.13 acquisisce le collezioni Akoma Ntoso
di Normattiva, sceglie una copia canonica per URN e genera Markdown con frontmatter v4,
manifest, indici, delta e artifact. La pubblicazione richiede il superamento dei controlli
di qualità. [Pipeline e configurazione](README.md)

## Normattiva

I confronti tra edizioni usano le appartenenze alle collezioni prima della deduplicazione.
Quando una collezione perde copertura o un atto rischia di perdere articoli o il suo
percorso pubblicato, il fallback conserva il contenuto precedente e lo registra nel
manifest. Le regressioni sui totali del corpus restano soggette ai controlli di qualità.

La pipeline recupera i payload AKN troncati e acquisisce le fonti integrative richieste.
La Costituzione ha un controllo di copertura dedicato basato sull’URN, poiché condivide
il codice redazionale con la legge costituzionale 1/1947. Le NTC 2018 e il decreto
modificativo del 2023 sono conservati come testi originari distinti.
[Requisiti di copertura](coverage-requirements.json)

## Gazzetta Ufficiale

`gazzetta-sync` conserva gli atti originali nella finestra recente e può integrarli
negli snapshot tramite `GAZZETTA_SERIES`. `gazzetta-archive` acquisisce in locale
fascicoli PDF, supplementi, volumi RUAN e testi dei singoli atti per gli anni offerti
dai cataloghi ufficiali. L’acquisizione storica è riprendibile tramite SQLite.

I PDF segnalati come mancanti dal sito e gli atti che rispondono con HTTP 400 sono
registrati come `missing`, con copertura `partial`. Le altre finestre proseguono.
Le pagine di blocco e gli errori di servizio fermano il run. I PDF dei fascicoli
restano disponibili come originali. L’OCR e l’estrazione degli articoli dai fascicoli
restano da implementare. [Archivio storico](docs/gazzetta-archive.md)

## Dataset e ricerca

`prepare` esporta documenti e passaggi in JSONL e Parquet e aggiorna un indice SQLite.
`embed` e `retrieve` supportano ricerca testuale, semantica e ibrida, con filtri di
fonte, tipo e validità temporale. Il dataset usa lo schema 5 e conserva provenienza,
date note e motivi di conservazione. Il contratto del manifest e del frontmatter
resta v4. Il confronto del 22 ottobre 2026 misura il recupero su un campione di 51
domande con risposta e 5 fuori corpus. [Dataset e valutazione](docs/data-and-retrieval.md)

## Verifica

In locale sono passati 178 test, Ruff e mypy. `pip_audit` ha segnalato 85 vulnerabilità
note in 6 pacchetti dell’ambiente locale e ha saltato tre pacchetti senza una
corrispondenza su PyPI. Lo stato di CI, deploy e copertura effettiva dell’archivio
richiede verifiche separate. [Workflow CI](.github/workflows/ci.yml)
