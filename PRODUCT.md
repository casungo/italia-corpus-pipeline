# Italia Corpus Pipeline

**Italian law as Git history.**

Aggiornato il 2026-12-12.

## Priorità

1. Rendere leggibili in Git le modifiche alla normativa italiana, con un file Markdown per atto e commit datati secondo le fonti.
2. Preservare i testi originali e la provenienza delle fonti.
3. Valutare un servizio RAG/MCP quando il dataset e la preservazione sono consolidati.

Il repository Git [casungo/italia-corpus](https://github.com/casungo/italia-corpus) è
la fonte di riferimento per gli snapshot Normattiva. La pipeline acquisisce le
collezioni Akoma Ntoso, sceglie una copia canonica per URN e genera Markdown con
frontmatter v4, manifest, indici, delta e artifact. [Pipeline e configurazione](README.md)

## Normattiva

I confronti tra edizioni usano le appartenenze alle collezioni prima della deduplicazione.
Quando una collezione perde copertura o un atto rischia di perdere articoli o il suo
percorso pubblicato, il fallback conserva il contenuto precedente e lo registra nel
manifest. Le regressioni sui totali del corpus restano soggette ai controlli di qualità.

Il gate blocca la pubblicazione degli snapshot che non superano i controlli.
`ALERT_WEBHOOK_URL` abilita gli avvisi per errori dello snapshot, fallback e arresti
anomali. Il container diventa `unhealthy` quando il heartbeat supera tre giorni o dopo
due snapshot falliti di seguito. Il contatore persistente si azzera al primo snapshot riuscito.

La pipeline recupera i payload AKN troncati e acquisisce le fonti integrative richieste.
La Costituzione ha un controllo di copertura dedicato basato sull’URN, poiché condivide
il codice redazionale con la legge costituzionale 1/1947. Le NTC 2018 e il decreto
modificativo del 2023 sono conservati come testi originari distinti.
[Requisiti di copertura](coverage-requirements.json)

## Gazzetta Ufficiale

La raccolta e la distribuzione pubblica della Gazzetta si concentrano sui testi
strutturati di cinque cataloghi: Serie Generale originaria, Serie Generale testuale,
Corte costituzionale, Unione europea e Regioni. I fascicoli PDF storici e l’OCR sono
fuori dal perimetro. L’archivio testuale riprende dai checkpoint SQLite e alimenta
la configurazione `gazzetta` di Hugging Face con cadenza indipendente da Normattiva.
[Archivio storico](docs/gazzetta-archive.md)

## EUR-Lex

La pipeline `eurlex` acquisisce regolamenti, direttive e decisioni UE in italiano.
Esporta i testi nella configurazione Hugging Face `eurlex`.

## Dataset e ricerca

`prepare` esporta documenti e passaggi in JSONL e Parquet e aggiorna un indice SQLite.
`publish-hf` prepara i Parquet, la scheda del dataset e le condizioni delle fonti per
Hugging Face. Dopo uno snapshot riuscito il runner può pubblicare automaticamente la
configurazione `normattiva` quando sono configurati repository e token.
`embed` e `retrieve` supportano ricerca testuale, semantica e ibrida, con filtri di
fonte, tipo e validità temporale. Il dataset usa lo schema 5 e conserva provenienza,
date note e motivi di conservazione. Il contratto del manifest e del frontmatter
resta v4. Il confronto del 22 ottobre 2026 misura il recupero su un campione di 51
domande con risposta e 5 fuori corpus. [Dataset e valutazione](docs/data-and-retrieval.md)

## Verifica

I controlli locali comprendono pytest, Ruff e mypy. Nella verifica precedente,
`pip_audit` ha segnalato 85 vulnerabilità in 6 pacchetti dell’ambiente locale e ha
saltato tre pacchetti senza una corrispondenza su PyPI. Lo stato di CI, deploy e
copertura effettiva dell’archivio richiede verifiche separate. [Workflow CI](.github/workflows/ci.yml)
