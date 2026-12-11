# Dati, fonti e ricerca

La pipeline principale continua a produrre snapshot verificati. I comandi descritti qui
scrivono artifact locali: non pubblicano, non avviano il servizio e non richiedono credenziali GitHub.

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

Le ricerche con `--vigente-al` richiedono un inizio di validità noto. `retrieve` permette
esplicitamente `--include-unknown-dates`, mantenendo `temporal_known=false` sui risultati.
I vecchi database privi di `articles_fts` vanno ricostruiti per la ricerca storica della CLI.
Questi intervalli non garantiscono che la fonte contenga l'intera storia di ogni articolo.

La Costituzione è acquisita dall'AKN ufficiale, controllando URN, codice e almeno 139 articoli.
Il codice `047U0001` è condiviso con un'altra legge: l'identità è la URN. I percorsi già
pubblicati sono mantenuti e il nuovo documento riceve un suffisso, senza spostare quello esistente.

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

## Condizioni delle fonti

Il codice conserva la licenza MIT e le attribuzioni del progetto originario. La licenza del
codice non sostituisce le condizioni dei dati. Normattiva e Gazzetta consentono la riproduzione
dei testi elettronici richiedendo menzione della fonte e del carattere gratuito e non autentico.
Il corpus è una rielaborazione informativa e non una pubblicazione ufficiale.

- [Note legali Normattiva](https://www.normattiva.it/staticPage/legal)
- [Avvertenza Gazzetta Ufficiale](https://www.gazzettaufficiale.it/)
- [Modello EmbeddingGemma 2, Apache 2.0](https://huggingface.co/google/embeddinggemma-2)
- [Modello E5 multilingual small, MIT](https://huggingface.co/intfloat/multilingual-e5-small)

Prima di una distribuzione pubblica, accompagnare testi e vettori con queste condizioni,
la provenienza e la configurazione del modello. Nessuna pubblicazione su Hugging Face,
API o interfaccia web fa parte di questa modifica.
