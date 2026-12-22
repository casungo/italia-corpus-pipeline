# Dati, fonti e ricerca

La pipeline principale produce gli snapshot verificati. Da uno snapshot locale si possono
preparare i Parquet, costruire un indice di ricerca e pubblicare su Hugging Face.

## Copertura e freschezza

`manifest.json.collection_status` distingue l'ultimo controllo, l'ultima acquisizione riuscita
per collezione, l'etichetta dell'edizione upstream e il numero di documenti conservati.
`coverage_date` identifica uno snapshot: non dimostra che ogni testo sia aggiornato a quel giorno.
`dataCreazione` di Normattiva resta un'etichetta, non un'impronta dei contenuti.
Un aggiornamento precedente non documentato rimane `null`.

I record del dataset indicano `preserved` e `preservation_reason`. I metadati temporali assenti
rimangono nulli; un identificativo XML irrisolto non diventa una data. Il parser riconosce
`FRBRExpression` e la variante storica `FRBRexpression`. L'evento `generation` non viene
equiparato automaticamente all'entrata in vigore.

Il conteggio degli articoli comprende gli allegati strutturati. Le intestazioni ricostruite
dal nome o dal testo dell'allegato portano `data-derived="true"`. Il confronto con lo storico
esclude queste intestazioni e verifica comunque il testo originale. Le note editoriali
restano leggibili e sono escluse dal conteggio. Se una versione precedente contava una nota
come articolo, il controllo verifica che tutti gli altri identificativi siano presenti in ordine.

Per le esportazioni V, in assenza di una data di abrogazione esplicita, il parser riconosce
anche l'avviso di abrogazione dell'intero provvedimento quando sostituisce con lo stesso testo
tutti gli articoli del corpo principale. In questo caso `stato_atto` vale `abrogato` e la data
di abrogazione resta sconosciuta.

Le ricerche con `--vigente-al` richiedono un inizio di validità noto. `retrieve` permette
esplicitamente `--include-unknown-dates`, mantenendo `temporal_known=false` sui risultati.
I vecchi database privi di `articles_fts` vanno ricostruiti per la ricerca storica della CLI.
Questi intervalli non garantiscono che la fonte contenga l'intera storia di ogni articolo.

La Costituzione è acquisita dall'AKN ufficiale, controllando URN, codice e almeno 139 articoli.
Il codice `047U0001` è condiviso con un'altra legge: l'identità è la URN. I percorsi già
pubblicati sono mantenuti e il nuovo documento riceve un suffisso, senza spostare quello esistente.

## Indici della release

Nei nuovi file `corpus.sqlite` (`PRAGMA user_version = 1`), gli indici FTS5 leggono il testo
dalle tabelle `documents` e `articles` tramite lo stesso `rowid`. Il database è un artefatto
di sola lettura. Per aggiornare i testi e i relativi indici si rigenera la release.
La CLI continua a leggere le versioni precedenti con le chiavi logiche originali.

La tabella `documents` include anche `data_pubblicazione` e `fonte`. Per confrontare la
Gazzetta con Normattiva si può indicare a `--normattiva-reference` o
`NORMATTIVA_REFERENCE_PATH` la cartella della nuova release verificata. Se la fonte
omette la data di pubblicazione, il solo codice redazionale non identifica una corrispondenza.
Con le vecchie release serve ancora lo snapshot con la cartella `atti/`.

## Gazzetta Ufficiale

Per il recupero storico dal 1861, fascicoli integrali, supplementi, volumi RUAN e RSS,
vedere [Archivio persistente della Gazzetta](gazzetta-archive.md). Il comando `gazzetta-sync`
descritto sotto rimane il percorso limitato alla finestra recente per la pipeline degli snapshot.

```bash
italia-corpus gazzetta-sync /percorso/gazzetta --since 2026-10-21 --until 2026-10-22 --series sg s1
italia-corpus gazzetta-act 'https://www.gazzettaufficiale.it/eli/id/2026/10/22/26A05527/sg' /percorso/gazzetta
```

Il primo comando scopre le pubblicazioni nella finestra ufficiale degli ultimi 30 giorni,
compresi i supplementi. Gli originali acquisiti e l'inventario rimangono nella cache anche
quando escono dalla finestra. Il secondo permette di acquisire singoli atti storici.
Non viene dichiarata una copertura storica completa attraverso l'elenco degli ultimi 30 giorni.

Le serie disponibili sono `sg`, `s1`, `s2`, `s3`, `s4`, `s5`, `p2`. La verifica iniziale
si concentra sulla Serie Generale e sulla Corte costituzionale; le altre serie richiedono
una verifica reale prima di dichiararne la copertura.

La cache conserva XML, risposte sorgenti, checksum e allegati PDF. Le richieste sono sequenziali,
con retry e pausa; solo URL HTTPS del dominio ufficiale sono accettati, anche nei redirect.
Un checkpoint di copertura viene avanzato dopo il completamento di tutte le pubblicazioni richieste.
I singoli atti già acquisiti possono essere riusati dopo un'interruzione, verificandone il checksum.

Gli allegati PDF vengono conservati integralmente; il testo estraibile viene aggiunto con layout.
Una scansione senza testo è marcata `requires_ocr`, non presentata come testo estratto.
Anche sezioni vuote e `text_complete=false` sono esplicite nell'inventario. Formule e tabelle
complesse devono essere controllate sull'originale: l'estrazione testuale non garantisce fedeltà grafica.

Per includere gli originali negli snapshot futuri, impostare nell'ambiente della pipeline:

```dotenv
GAZZETTA_SERIES=sg,s1
```

La raccolta è opt-in. `GAZZETTA_SINCE` può restringere l'avvio iniziale e va poi rimosso per
usare la finestra mobile. Questa configurazione non è stata attivata sul servizio installato.
Disattivare la raccolta conserva gli originali precedenti, marcandoli come non aggiornati.

Gli originali sono in `originals/`, separati dagli atti consolidati in `atti/`. Una corrispondenza
fra fonti richiede codice redazionale e data di pubblicazione coincidenti e non ambigui.
Un codice da solo non basta. `source-aliases.json` registra la relazione, mentre
`gazzetta-provenance.json` conserva fonti, finestre controllate, allegati e checksum.
Le NTC 2018 restano un testo originario: le modifiche successive vanno acquisite come atti distinti.

## Dataset e frammenti

```bash
italia-corpus prepare /percorso/snapshot /percorso/dataset --max-chars 1000
```

Produce `documents.jsonl`, `documents.parquet`, `chunks.jsonl`, `chunks.parquet`, `search.sqlite`
e `dataset.json`. Il formato dati ha `schema_version=5`; il manifest e l'indice del corpus
mantengono il loro contratto v4. I record contengono fonte, URN, identità canonica, collezioni,
versione, validità, conservazione e hash. Le esportazioni Parquet sono scritte in lotti.

Gli articoli sono suddivisi in passaggi limitati, senza eliminare preamboli o allegati.
Il limite in caratteri è indipendente dal modello. Per E5, i passaggi che superano il limite
di token sono suddivisi in finestre, mantenendo tutto il contenuto e il prefisso di ricerca;
i vettori vengono aggregati con una media pesata per lunghezza e poi normalizzati.
Questa politica è registrata nella configurazione. Gli input Gemma oltre il limite e le
query troppo lunghe vengono rifiutati, senza troncamento silenzioso.

L'indice aggiorna i documenti cambiati e rimuove quelli assenti nel nuovo snapshot.
Data dello snapshot, data di acquisizione e stato di conservazione aggiornano la provenienza
senza costringere a ricostruire i passaggi invariati. Gli embedding dipendono da testo e titolo,
revisione del modello e configurazione, e vengono riusati quando questi elementi non cambiano.

## Modelli e ricerca

Installazione CPU, separata dalle dipendenze della pipeline ordinaria:

```bash
uv pip install --python .venv/bin/python torch torchvision --index-url https://download.pytorch.org/whl/cpu
uv pip install --python .venv/bin/python -e '.[retrieval]'
italia-corpus embed --database /percorso/dataset/search.sqlite --model google/embeddinggemma-2 --dimensions 256
italia-corpus retrieve 'termini di conclusione del procedimento amministrativo' --database /percorso/dataset/search.sqlite
```

È supportato anche `intfloat/multilingual-e5-small`. L'encoder risolve e registra una revisione
immutabile, usa i prefissi specifici di ciascun modello, disabilita i componenti audio e video
di Gemma e normalizza dopo l'eventuale riduzione delle dimensioni. I pesi vengono eseguiti
in float32, su CUDA quando disponibile e altrimenti su CPU, rispettando `WORKER_PROCESSES`
per i thread CPU; non viene eseguito codice remoto del repository del modello.

`embed` salva ogni lotto e riprende da dove è stato interrotto. Più modelli possono coesistere
nello stesso database. I vettori di un'altra revisione o relativi a contenuti cambiati non
vengono usati per una query. `retrieve` supporta `lexical`, `semantic` e `hybrid` con fusione
dei ranghi, filtri di fonte, tipo di atto, formato della fonte e validità temporale.
La ricerca vettoriale legge blocchi limitati: non carica tutti i vettori in RAM.

## Valutazione riproducibile

```bash
italia-corpus benchmark-sample /percorso/snapshot benchmarks/legal-retrieval-it.jsonl /percorso/campione
italia-corpus prepare /percorso/campione /percorso/dataset-campione --max-chars 1000
italia-corpus benchmark benchmarks/legal-retrieval-it.jsonl --database /percorso/dataset-campione/search.sqlite --mode lexical --output /percorso/testuale.json
```

Il benchmark riusa il modello tra domande. In modalità semantica e ibrida, le domande
consecutive con lo stesso filtro temporale condividono la lettura dei vettori in gruppi
di massimo 64. In `details`, `elapsed_seconds` indica il tempo medio per domanda nel gruppo.
Il valore complessivo misura la durata effettiva del benchmark. Per misurare la latenza
di una singola richiesta, usare `retrieve`.

Ripetere `embed` e `benchmark` per ciascun modello e per le modalità semantica e ibrida.
`italia-corpus compare benchmarks/legal-retrieval-it.jsonl --database /percorso/dataset-campione/search.sqlite --output /percorso/confronto.json`
esegue il confronto completo e salva la scelta, ordinata per recall, MRR e infine tempo.
La CLI usa poi la modalità e il modello scelti, salvo un `--mode` esplicito.
Il seed contiene 51 domande con riferimenti ad articoli e 5 domande estranee al corpus.
Il comando rifiuta riferimenti attesi assenti dal dataset. Misura hit rate, recall e MRR
sulle domande con risposta; conserva le altre per calibrare un'eventuale soglia di astensione.
La sola similarità non dimostra che una domanda abbia una risposta.

Il campione include integralmente gli articoli attesi e una selezione deterministica di atti
distrattori. È una verifica tecnica iniziale: non è un benchmark indipendente con validazione
professionale, né una prova della qualità su tutta la legislazione o della copertura storica.
I casi temporali con intervalli certi sono verificati anche nei test del parser e della ricerca;
il seed reale non attribuisce date storiche a passaggi che ne sono privi nella fonte.

Il [confronto locale del 22 ottobre 2026](../benchmarks/baseline-2026-10-22.json) usa
388 documenti e 1.961 passaggi. Fra le 51 domande con risposta, la ricerca testuale recupera
l'articolo atteso nei primi dieci risultati in 49 casi, Gemma in 50, E5 in 51.
La scelta iniziale è quindi E5 semantico a 384 dimensioni; entrambe le modalità ibride restano
disponibili. Questa scelta va rivalutata su un insieme indipendente e più ampio.

## Distribuzione su Hugging Face

```bash
italia-corpus publish-hf /percorso/staging --snapshot /percorso/snapshot \
  --gazzetta-archive /percorso/archivio-gazzetta --dry-run
```

Il comando accetta uno o entrambi gli input. Per ogni configurazione presente crea
`documents.parquet`, `chunks.parquet` e `dataset.json`. La directory di staging contiene
anche la scheda del dataset e le condizioni delle fonti. `--dry-run` verifica i Parquet
localmente e si può usare senza token. Per pubblicare, installare `italia-corpus[hf]`,
indicare `--repo-id owner/dataset` o impostare `HF_DATASET_REPO` e fornire
`HF_TOKEN` o `HF_TOKEN_FILE`. Ogni export usa una directory di staging nuova o vuota.

Il runner Docker può aggiornare `normattiva` dopo uno snapshot riuscito impostando
`HF_DATASET_REPO` e il token. Per usare un secret da file, abilitare le due voci
`hf_token` in `compose.yaml` e impostare `HF_TOKEN_FILE=/run/secrets/hf_token`.
Un errore Hugging Face viene registrato separatamente dall'esito dello snapshot Git.
Per aggiornare `gazzetta` si può usare il comando con il solo archivio testuale.
Le configurazioni e gli split seguono la
[configurazione dei dataset su Hugging Face](https://huggingface.co/docs/hub/datasets-manual-configuration).

## Condizioni delle fonti

Il codice conserva la licenza MIT e le attribuzioni del progetto originario. La licenza del
codice non sostituisce le condizioni dei dati. Normattiva e Gazzetta consentono la riproduzione
dei testi elettronici richiedendo menzione della fonte e del carattere gratuito e non autentico.
Il corpus è una rielaborazione informativa e non una pubblicazione ufficiale.

- [Note legali Normattiva](https://www.normattiva.it/staticPage/legal)
- [Avvertenza Gazzetta Ufficiale](https://www.gazzettaufficiale.it/)
- [Modello EmbeddingGemma 2, Apache 2.0](https://huggingface.co/google/embeddinggemma-2)
- [Modello E5 multilingual small, MIT](https://huggingface.co/intfloat/multilingual-e5-small)

Prima di distribuire i vettori, accompagnarli con queste condizioni, la provenienza
e la configurazione del modello.

## TODO per RAG/MCP

La scansione lineare in SQLite dei vettori float32 resta in uso per semplicità.
Le priorità attuali sono il dataset pubblico e la preservazione dei testi. Quando
verrà aggiunto un servizio RAG/MCP a bassa latenza, misurare su tutto il corpus un
indice ANN (`usearch`, `hnswlib` o `faiss`) e una ricerca in due stadi, con FTS5
per selezionare i candidati e riordinamento vettoriale.
