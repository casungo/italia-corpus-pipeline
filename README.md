# Italia Corpus Pipeline

**Italian law as Git history.**

[Italia Corpus](https://github.com/casungo/italia-corpus) conserva gli atti in Markdown.
La pipeline `normattiva` ricostruisce le versioni degli atti e pubblica gli snapshot Git.
Le pipeline `gazzetta` ed `eurlex` acquisiscono rispettivamente i testi originali della
Gazzetta Ufficiale e la normativa europea in italiano. Le tre configurazioni di Hugging
Face usano gli stessi identificatori.

## Cronologia Git

Con un checkout nuovo, `docker compose up -d` avvia subito la ricostruzione
locale delle collezioni Normattiva disponibili. Servono spazio per gli ZIP,
SQLite e Git e tempo per convertire tutte le versioni. Per una prima prova
limitata ai Codici usa un volume separato.

```bash
HISTORY_COLLECTIONS=Codici NORMATTIVA_DATA_DIR=./prova-codici docker compose up -d normattiva
docker compose logs -f normattiva
git --git-dir=prova-codici/download-cache/history/history.git log --format="%aI %s" -- atti/042U0262.md
```

Per la prova crea prima `prova-codici` con permessi di scrittura per UID 1000
e imposta `PUBLISH_TARGET=local` nel file di ambiente. Per impostazione predefinita
il container usa il volume Docker `normattiva-data`. Le cartelle configurate in
`NORMATTIVA_DATA_DIR` o `ITALIA_CORPUS_DATA_DIR` hanno precedenza.

### Ramo history

Il ramo contiene solo gli atti. Il primo commit raccoglie i testi documentati
al 1° gennaio 1970. Per gli atti precedenti serve una versione di vigenza
o una data di entrata in vigore, senza abrogazione già nota a quella data.
I successivi originali documentano la pubblicazione. Le versioni seguono la
data `VIGENZA` del membro M, inclusi gli allegati. L'ordinale Vn e la data di
download non datano il testo. Un orario esplicito con fuso, coerente con il
giorno, vale per autore e commit. Altrimenti Git usa le 12:00 di Roma.
La sola edizione O non prova la vigenza. Le esclusioni iniziali sono in
`excluded_baseline`. Una collezione con solo V blocca la ricostruzione.

Il runner controlla numero di atti, ETag e lunghezza per ogni formato.
Se manca un'impronta affidabile ripete il download. Le nuove edizioni
aggiornano solo gli archivi cambiati. Anche senza nuovi ZIP il controllo
riprende le versioni che nel frattempo hanno raggiunto la data prevista.
Ogni ciclo considera tutti gli eventi intermedi, identifica gli atti tramite
URN, codice redazionale e data di pubblicazione e confronta i corpi Markdown.
Due decreti con la stessa URN e lo stesso codice pubblicati in giorni diversi
conservano cronologie separate. Al primo avvio la
migrazione di `history.sqlite` conserva le versioni già indicizzate e ricrea
i piani di sincronizzazione. Due testi incompatibili per lo stesso atto e
giorno, una perdita di copertura o una correzione retroattiva non verificata
fermano l'intero aggiornamento. Il ramo resta sull'ultimo commit verificato.

In `/data/download-cache/history/` si trovano gli ZIP in `archives/`, gli XML
diretti in `sources/`, gli indici in `history.sqlite`, il repository bare
`history.git`, il registro degli eventi `state.json` e il rapporto `report.json`.
Conserva la directory insieme al database. Gli ZIP storici occupano spazio
anche dopo una sincronizzazione riuscita. In caso di errore leggi
`failure.json` e i log. Il retry riparte dai membri indicizzati e recupera un
eventuale aggiornamento interrotto tra il cambio del riferimento Git e la
scrittura dello stato. Git comprime e verifica gli oggetti, le date e i testi
finali prima di spostare il ramo. Per esaminare una data precedente usa
un'altra directory.

```bash
italia-corpus normattiva history ./prova --sync --collection Codici --dry-run
italia-corpus normattiva history ./prova --sync --collection Codici
git --git-dir=prova/history.git fsck --strict
```

Il dry-run della cronologia scarica e indicizza senza creare commit.
Il dry-run degli snapshot resta disponibile con `normattiva --dry-run --baseline`.

### Snapshot e pubblicazione

`PUBLISH_TARGET=local` mantiene la cronologia sul disco. Per gli snapshot
configura `github` o `git` e le credenziali. Il runner riusa gli archivi
verificati e ricostruisce le revisioni fra il vecchio testo e quello nuovo.
Un cambiamento testuale Normattiva senza riscontro nella cronologia blocca
lo snapshot. Restano attivi i controlli di copertura, i tag e gli artifact.
Se la release fallisce dopo il push, il rollback aggiunge un commit che
ripristina l'albero precedente e rimuove il tag nello stesso push atomico.

Solo `PUBLISH_HISTORY=1` abilita anche il push del ramo `history`, dopo il
successo dello snapshot completo. Il push è separato e accetta solo avanzamenti
del ramo. Se fallisce, lo snapshot resta disponibile e il runner ritenta.
Un ramo remoto divergente richiede verifica manuale. Non usare filtri con
la pubblicazione. `NORMATTIVA_HISTORY=0` con un target Git ripristina il ciclo
snapshot precedente. Gazzetta ed EUR-Lex restano nei rispettivi profili.

### Pilota sui Codici dal 1970

Per ricostruire la collezione **Codici** in una nuova directory locale:

```bash
italia-corpus normattiva history ../history-1970 --download --workers 3
```

La directory contiene gli ZIP originali, vigenti e multivigenti in `sources/`,
le versioni con i rispettivi hash in `history.sqlite`, il rapporto `report.json`
e il repository Git `codici/` sul ramo `history`, senza remoti. Per riprendere
un'importazione interrotta ripeti il comando. Un archivio già indicizzato deve
mantenere lo stesso SHA-256. Il comando rifiuta di sovrascrivere il repository.

Il primo commit contiene l'ultima versione disponibile per ogni codice al
1° gennaio 1970. I testi precedenti restano negli ZIP e nel database.
Le pubblicazioni successive usano la data dell'originale. Le altre modifiche
seguono la data `VIGENZA` del membro multivigente, che può cambiare anche
quando la data del decreto che approva un codice rimane invariata.
Il pilota raggruppa i cambiamenti di testo per giorno e usa le 12:00 di Roma
come ora convenzionale. La mezzanotte italiana del 1° gennaio 1970 precede
l'epoca Unix. Con `--until YYYY-MM-DD` puoi anticipare la data finale.

Il controllo confronta il corpo Markdown con le edizioni originali e vigenti.
Se la data finale precede l'esportazione vigente, `current_match` resta nullo.
Per le discordanze con il vigente, `--download` richiede il testo a Normattiva
sia al giorno della versione sia alla data finale. Senza questa opzione servono
le copie locali. Se le due risposte confermano lo stesso archivio, il rapporto
indica quale testo è stato scelto. Per i casi non risolti il pilota conserva
il multivigente e riporta il codice in `unresolved`. Le annotazioni editoriali
possono essere posteriori alla data della versione. La collezione odierna
non certifica la copertura di tutta la legislazione in vigore nel 1970.

#### Verifiche sulle fonti discordanti

Per il Codice della navigazione il confronto ammette una differenza nel
separatore tra rubrica e primo paragrafo. Il testo in Git resta quello
dell'archivio multivigente. Le altre differenze restano visibili nel rapporto.

Per il Codice penale, [history_review.py](src/italia_corpus/history_review.py)
riconosce tramite SHA-256 il file multivigente verificato nel pilota del
12 dicembre 2026. La ricostruzione richiede anche le esportazioni del 1° gennaio
1970 e delle date a cavallo dei cambiamenti di ottobre e novembre 2026.
La verifica si interrompe se i testi non rispettano i confronti previsti.

- L'articolo 586 usa la lezione «preveduto» dell'esportazione del 1970, riscontrabile
  anche nella [Gazzetta del 1930](https://www.gazzettaufficiale.it/eli/gu/1930/10/26/251/sg/pdf#page=55).
  La correzione vale solo per le versioni con l'intero articolo identico a quello iniziale.
- Il 23 e il 31 ottobre sono ricostruiti dai testi diretti. La nota alla sentenza
  196/2026 entra il [18 novembre, giorno di pubblicazione in Gazzetta](https://www.gazzettaufficiale.it/do/gazzetta/downloadPdf?dataPubblicazioneGazzetta=20261118&edizione=0&estensione=pdf&home=&numPagina=3&numeroGazzetta=46&numeroSupplemento=0&progressivo=0&tipoSerie=S1).
  La data indica la pubblicazione della nota nel pilota, senza attribuire
  quel giorno all'aggiornamento della banca dati.
- Le righe derivate in SQLite usano `Codici-M+586` e `direct`. Le righe degli
  archivi O, M e V conservano i testi ricevuti. Il campo `current_match`
  confronta gli archivi iniziali. `resolution` descrive la scelta finale.

#### Compressione Git

L'importazione invia a Git le versioni dello stesso atto una dopo l'altra.
I commit richiamano i contenuti per identificatore in ordine cronologico.
In questo modo Git può comprimere le differenze tra versioni vicine senza
cambiare l'ordine dei commit.

## Garanzie

Ogni esecuzione completa tutte le collezioni prima di modificare il repository:

1. scarica e apre gli ZIP con protezione da path traversal e symlink;
2. estrae i metadati di tutti gli XML;
3. sceglie deterministicamente un documento canonico per URN;
4. costruisce l'indice globale e renderizza `atti/<codice_redazionale>.md`, aggiungendo un
   suffisso stabile derivato dalla URN quando Normattiva riutilizza lo stesso codice;
5. genera manifest, indici, delta e artifact;
6. applica i quality gate e pubblica i commit e il tag con un push atomico, poi rende disponibile la release.

XML scartati, metadati obbligatori mancanti, documenti scomparsi, regressioni nei conteggi o nei link interrompono la pubblicazione. I link esterni (riferimenti ad atti fuori dal corpus) possono crescere solo se i link interni crescono almeno quanto loro: un aumento alimentato da espansione organica passa, un aumento esterno-dominato no. **Fallback per collezione in regressione**: se l'edizione nuova di una collezione copre meno atti di quella pubblicata (es. Normattiva ritira il formato VIGENTE e pubblica solo gli ORIGINALI), la collezione non viene aggiornata — lo snapshot mantiene il suo ultimo contenuto valido, il resto si aggiorna, e il manifest lo marca nel campo `fallbacks` con un errore nei log. Le regressioni sull'insieme totale (atti, articoli, link complessivi) restano fail-closed. Le eccezioni intenzionali devono essere registrate in `quality-exceptions.json` con `metric`, `collection`, `expected_value`, `reason` ed `expires`: un valore diverso resta fail-closed.

Se un payload vigente è troncato esattamente a 1 MiB, la pipeline prova l'esportazione Akoma Ntoso
del singolo atto e la accetta solo dopo la normale validazione.

Gli atti fondamentali segnalati nelle issue #2 e #3 hanno gate dedicati. Se DPR 380/2001, DPR 151/2011
o D.Lgs. 152/2006 non arrivano dalle collezioni, vengono acquisiti dal testo vigente Normattiva.
Stesso trattamento per i target di riferimento più ricorrenti fuori collezione (censimento sui
render): legge 889/1931, r.d.l. 1071/1935, legge 1643/1962 (ENEL), legge 689/1981, legge 400/1988,
legge 241/1990 e legge 196/2009. La Costituzione viene acquisita dall'esportazione AKN
ufficiale con controllo di identità e copertura; il codice redazionale condiviso con la legge
cost. 1/1947 viene distinto tramite URN, conservando i percorsi già pubblicati. Le NTC 2018 (`18A00716`) vengono estratte dal PDF
ufficiale della Gazzetta e marcate come testo originario, non consolidato con il decreto
modificativo del 2023.

## Formato

Il frontmatter v4 espone lo stato temporale dell'atto e gli articoli riportano intervalli risolti:

```yaml
schema_version: 4
urn: urn:nir:stato:decreto.legislativo:2003-06-30;196
codice_redazionale: 003G0218
stato_atto: vigente
versione_data: 2026-07-18
entrata_in_vigore: 2004-01-01
abrogazione_data: null
fonte_versione: vigente
vigente: true # compatibilità, deprecato
```

`manifest.json` è la fonte dei conteggi pubblici, inclusi quelli in `by_collection`.
`collections/*.json` descrive l'appartenenza logica alle collezioni; `urn-index.json` risolve ogni
URN verso il percorso canonico e ogni codice redazionale verso uno o più atti. `corpus.sqlite`
espone gli intervalli interrogabili nella tabella `articles`.

## Artifact della release

Il recupero storico dei fascicoli, supplementi e testi della Gazzetta è
descritto in [Archivio persistente della Gazzetta](docs/gazzetta-archive.md).
L'acquisizione è locale e riprendibile; non implica una pubblicazione né una copertura già completa.

- `markdown.tar.zst`
- `corpus.jsonl.zst`
- `corpus.parquet`
- `corpus.sqlite` con FTS5
- `manifest.json`, `urn-index.json`, `delta.json`
- `SHA256SUMS`

Le release sono immutabili e denominate `snapshot-YYYY-MM-DD`.

## Container persistente

Il container sostituisce il runner GitHub per le esecuzioni complete. Il loop di controllo vive
interamente nel processo Python (`python -m italia_corpus --loop`), quindi `docker stop` termina
snapshot e attese in modo pulito. Tiene ZIP verificati e download `.partial` in un volume durante
i retry; dopo uno snapshot riuscito elimina le edizioni superate e conserva solo i dati della
versione corrente. Non espone porte HTTP e non contiene token nell'immagine.

Il container gira come utente non privilegiato con UID/GID 1000: la directory montata in `/data`
deve essere scrivibile per quell'utente (`chown -R 1000:1000`). Il loop aggiorna `/data/.heartbeat`
a ogni iterazione e il healthcheck di `compose.yaml` segnala il container come unhealthy se il
file resta fermo più di tre giorni.

```bash
cp .env.example .env
printf '%s' 'github_pat_...' > github_token
chown 1000:1000 github_token
docker compose up -d --build
docker compose logs -f
```

Per pubblicare gli snapshot nel tuo corpus, configura in `.env`:

```dotenv
PUBLISH_TARGET=github
GITHUB_USERNAME=your-github-username
GITHUB_TARGET_REPO=italia-corpus
NORMATTIVA_DATA_DIR=/mnt/storage/DATA/italia-corpus-runner
CHECK_INTERVAL_SECONDS=86400
FULL_RUN_INTERVAL_SECONDS=2592000
TZ=Europe/Rome
RUN_DAYS=mon,wed,thu
RUN_AT=09:00
RETRY_DELAY_SECONDS=3600
WORKER_PROCESSES=2
```

Il token sta nel file `github_token`, montato come Docker secret. Deve poter scrivere nel repository
target. Dopo la prima ricostruzione il container controlla la fonte lunedì, mercoledì
e giovedì alle 09:00, ora italiana. In caso di errore riprova dopo `RETRY_DELAY_SECONDS`. `RUN_DAYS` accetta giorni separati da virgole
(`mon,tue,wed,thu,fri,sat,sun`); `RUN_AT` imposta l'orario `HH:MM` nel fuso `TZ`.
Il controllo avvia uno snapshot completo solo se trova variazioni o se è scaduto
`FULL_RUN_INTERVAL_SECONDS` (30 giorni). Uno snapshot già avviato continua fino al termine,
anche fuori orario; non vengono avviati run sovrapposti né recuperati gli slot persi.
Per cambiare calendario, modifica `.env` e ricrea il servizio con `docker compose up -d`.

Impostando sia `RUN_DAYS=` sia `RUN_AT=` si ripristina il controllo immediato all'avvio,
poi ogni `CHECK_INTERVAL_SECONDS`, con retry dopo `RETRY_DELAY_SECONDS`.
Cache e download parziali rimangono nel volume. Per una prova manuale immediata,
che ignora il calendario:

```bash
docker compose run --rm normattiva --once
```

`WORKER_PROCESSES` limita i processi di discovery e rendering, i thread di compressione
Zstandard e il pool CPU di Arrow. Il valore predefinito è 2, adatto al limite di 2,5 CPU
del servizio. Deve essere un intero positivo. I checksum degli artifact vengono calcolati
a blocchi, senza caricare l'intero file in memoria.

Il controllo leggero confronta formato, numero di atti, ETag e dimensione dei pacchetti:
il solo cambio di `dataCreazione`, o l'assenza della cache locale, non forza un nuovo run.
Impronte mancanti o incomplete restano motivo di elaborazione completa; il controllo
completo periodico rimane attivo.

### Copertura e fallback

Il confronto fra edizioni usa tutti gli URN presenti in ciascuna collezione, prima di
scegliere la copia canonica degli atti condivisi. Le statistiche per collezione includono
gli atti condivisi; il totale del corpus conta ogni documento una sola volta.
Se scompare davvero un atto da una collezione, il fallback conserva i contenuti pubblicati.
I controlli sulle perdite complessive restano attivi anche con fallback.
Se cambia il percorso di un URN già pubblicato o diminuisce il numero di articoli di un
documento, viene conservato solo quel documento: `fallbacks` lo identifica con `urn` e
`reason`. I vecchi percorsi restano disponibili anche per i riferimenti degli altri atti.

Il manifest conserva anche `document_articles`, con il numero di articoli per percorso,
per confrontare le versioni senza rileggere tutti i Markdown. I vecchi snapshot e le
voci mancanti o non valide vengono controllati leggendo il documento pubblicato.

I vecchi snapshot potevano dichiarare più atti dei file effettivi a causa del doppio
conteggio dei documenti conservati. Al primo confronto questi conteggi vengono ricostruiti
dai file pubblicati, senza riscrivere le vecchie release. Una diminuzione di quel totale
non indica quindi, da sola, una perdita di documenti.

### Destinazioni di pubblicazione

`PUBLISH_TARGET=github` crea o aggiorna una repository GitHub, pubblica release e carica gli
artifact. `PUBLISH_TARGET=git` supporta GitLab, Codeberg, Gitea e qualsiasi server Git:

```dotenv
PUBLISH_TARGET=git
GIT_TARGET_URL=https://git.example.com/owner/italia-corpus.git
GIT_TARGET_BRANCH=main
GIT_TARGET_USERNAME=x-access-token
PUBLISH_TOKEN_FILE=/run/secrets/github_token
```

Con il target Git generico, il container fa clone, commit e tag atomico. Non crea repository,
release o asset perché quelle API non sono standard tra i provider. Per SSH, ometti il token e usa
un URL `ssh://` con le credenziali Git disponibili nel container.

## Installazione locale e pipeline

Richiede Python 3.13 e Git.

```bash
python -m pip install -e '.[dev]'
cp .env.example .env
italia-corpus normattiva /percorso/con-spazio-sufficiente
italia-corpus normattiva --dry-run --baseline /percorso/snapshot-precedente /percorso/con-spazio-sufficiente
italia-corpus normattiva --dry-run --smoke-test /percorso/con-spazio-sufficiente
italia-corpus normattiva --dry-run --download-cache /percorso/cache /percorso/con-spazio-sufficiente
```

Variabili obbligatorie: `GITHUB_USERNAME`, `GITHUB_TARGET_REPO` e un token tra `GITHUB_TOKEN_1` …
`GITHUB_TOKEN_20`, `GITHUB_TOKEN`, oppure un token file letto da `GITHUB_TOKEN_FILE` o
`PUBLISH_TOKEN_FILE` (che vale anche per `GIT_TARGET_TOKEN`). `GITHUB_TARGET_REPO` accetta sia
`italia-corpus` sia `owner/italia-corpus`; se deve creare la repository, la crea pubblica. Il token
viene passato a Git tramite configurazione di processo e non viene inserito nel clone URL.

Con `--dry-run` la pipeline non inizializza GitHub e non crea commit, tag o release. Snapshot e artifact restano nella directory `italia-corpus-dry-run-*` stampata a fine esecuzione; `--baseline` abilita i controlli di regressione contro un manifest precedente.

`--smoke-test` prova tutte le collezioni disponibili, ma converte al massimo i primi 1.000 XML di ciascun archivio. Se una collezione resta irraggiungibile, vuota o non valida dopo tutti i retry, registra un warning e continua con le altre; gli XML scaricati restano invece soggetti agli stessi controlli fail-closed della pipeline completa. Verifica conversione, manifest e artifact senza applicare i gate di copertura che richiedono il corpus completo. La pipeline completa non salta mai una collezione non disponibile.

Gli ZIP validi vengono conservati per nome, formato e `dataCreazione` upstream. Ogni archivio ha
un checksum SHA-256 ed è registrato in `inventory.json`; prima del riuso vengono verificati
checksum e inventario, mentre i CRC dei membri vengono controllati alla lettura durante la
conversione, così il riuso non ri-decomprime gli archivi. Un retry dello stesso snapshot riusa
quindi solo pacchetti integri della medesima edizione; `--download-cache` permette di collocare
esplicitamente questa cache fuori dalla directory di lavoro. Il container conserva la cache anche
dopo un tentativo fallito e ripete il full run in autonomia. I log riportano avanzamento per
collezione, formato effettivo, cache hit/miss, XML letti e tempi.

Il comando storico `italia-corpus-pipeline` resta disponibile per Normattiva.
Compose usa `NORMATTIVA_DATA_DIR` e, se manca, legge ancora `ITALIA_CORPUS_DATA_DIR`.

## CLI per gli utenti

```bash
italia-corpus download
italia-corpus verify
italia-corpus get --urn 'urn:nir:stato:decreto.legislativo:2003-06-30;196'
italia-corpus get --urn 'urn:nir:stato:regio.decreto:1930-10-19;1398' --article art-575 --vigente-al 2024-01-01
italia-corpus search 'protezione dati' --vigente-al 2024-01-01
```

I comandi restituiscono `0` per successo, `1` per assenza/verifica fallita e `2` per errore d'uso o configurazione. Aggiungere `--json` prima del sottocomando per output machine-readable.

## Sviluppo

```bash
python -m pytest
python -m ruff check .
python -m mypy
```

La CI esegue parser, golden multi-collezione, sicurezza ZIP, riproducibilità, manifest, SQLite e controlli statici su Linux, oltre ad audit delle dipendenze e secret scanning. Le pubblicazioni complete sono affidate al container persistente; il rollout v4 e la transizione dal layout legacy sono descritti in `docs/rollout.md`.

## Dataset e ricerca semantica

Le nuove acquisizioni, gli originali Gazzetta, i metadati di freschezza e i comandi locali
`prepare`, `embed`, `retrieve` e `benchmark` sono descritti in
[docs/data-and-retrieval.md](docs/data-and-retrieval.md). Le release includono anche
`chunks.jsonl.zst` e `chunks.parquet`. La raccolta Gazzetta è configurabile e non è stata
attivata sul servizio installato da questa modifica.
