# Prestazioni locali del 12 dicembre 2026

Confronto con `italia-corpus-script` a `f5ac826` sul corpus `2fa07f5c6a`.
Macchina con Intel Core i5-6500, 4 core e 15 GiB di RAM, Python 3.13.5 e SQLite 3.46.1.
Le prove hanno usato cartelle temporanee. I servizi di acquisizione e pubblicazione
sono esclusi dalle misure.

## Database della release

| Misura sul corpus completo (disco SSD) | Prima (`f5ac826`) | Dopo |
| --- | ---: | ---: |
| Dimensione in byte | 6.952.280.064 | 4.155.023.360 |
| Atti | 191.049 | 191.049 |
| Articoli | 938.354 | 938.354 |
| Tempo di costruzione (wall) | 233,9 s | 95,2 s |
| Tempo CPU del processo | 147,8 s | 120,8 s |
| Picco di memoria residente | 846 MiB | 1.502 MiB |

La dimensione scende del 40,2% (−2,80 GB) e il tempo reale di costruzione sul corpus intero
scende del 59,3% (2,46× più veloce) grazie alla scrittura parallela su due connessioni
(`documents` + `documents_fts` + `articles` in parallelo ad `articles_fts` su file ausiliario
poi unito tramite le tabelle ombra FTS5), `page_size=8192`, `pgsz=16384`, `automerge=0`,
indici secondari creati dopo il caricamento e lettura/parsing in coda limitata.

Su 19.105 atti reali (un Markdown ogni dieci) scritti su tmpfs con 3 coppie alternate dopo
warm-up, la mediana scende da 12,65 s a 8,02 s (−36,6%, minimo 5,76 s) e la dimensione da
703,8 a 422,8 MB. Sul corpus completo, le ricerche FTS5 restano equivalenti o più rapide
(mediana di 5 esecuzioni con `LIMIT 20`: `legge` 177,5 → 170,2 ms, `codice civile`
15,3 → 14,0 ms, `omicidio` 0,45 → 0,64 ms).

I `rowid` e tutti i campi preesistenti coincidono per ciascun atto e articolo. Il controllo
di integrità SQLite (`PRAGMA integrity_check`), le chiavi esterne (`PRAGMA foreign_key_check`)
e gli `integrity-check` di `documents_fts` e `articles_fts` passano senza errori.
La CLI mantiene i campi JSON originali. Nel database si aggiungono `fonte` e
`data_pubblicazione` per ricostruire le identità senza aprire ogni Markdown.

## Artefatti di release, preparazione dataset e parsing

Misure su atti reali del corpus `2fa07f5c6a` (3 coppie alternate, mediane):

| Operazione | Campione | Prima (`f5ac826`) | Dopo | Variazione |
| --- | --- | ---: | ---: | ---: |
| `build_artifacts` completo | 4.000 atti | 6,69 s | 3,79 s | −43,4% (1,77×) |
| `prepare_dataset` (SQLite + JSONL + Parquet) | 2.000 atti | 5,62 s | 4,65 s | −17,2% (1,21×) |
| `parse_frontmatter` | 19.105 atti | 258 ms | 126 ms | −51,2% (2,05×) |

In `build_artifacts`, il pool `ProcessPoolExecutor` viene avviato prima dei thread Arrow/zstd/SQLite
per preservare `fork` COW, l'analisi degli articoli avviene una sola volta per documento,
i Parquet vengono compressi in background e `SHA256SUMS` viene calcolato in parallelo.
Tutti e 9 gli artefatti non SQLite (`markdown.tar.zst`, `corpus.jsonl.zst`, `chunks.jsonl.zst`,
`corpus.parquet`, `chunks.parquet` e metadati) mantengono lo stesso identico SHA-256.
Anche `documents.jsonl` e `chunks.jsonl` di `prepare_dataset` mantengono SHA-256 identici.

## Ricerca con data e riconciliazione

Nel corpus locale tutti gli articoli hanno `valid_from` nullo. Per la ricerca di
`articolo` al 1° gennaio 2024, il nuovo indice esclude subito ogni candidato.
Nello stesso processo ho misurato 23,2 ms con la nuova versione, 42,32 s con
quella precedente e 0,76 ms ripetendo la nuova. I tempi comprendono l'apertura
del database ed escludono l'avvio di Python. Il carico del disco e la cache incidono
su queste misure. Entrambe le versioni restituiscono zero risultati.

Per misurare anche le ricerche con risultati, ho copiato un file ogni 100 fra gli
atti ordinati per nome. Alle sole copie ho aggiunto una data di pubblicazione
e una data iniziale di validità di prova. Il campione comprende 1.911 atti e 8.793
articoli. La tabella riporta le mediane di 11 esecuzioni di `search` con
`--vigente-al 2024-01-01`, inclusa l'apertura del database, escluso l'avvio di Python.

| Query | Prima | Dopo |
| --- | ---: | ---: |
| articolo | 23,97 ms | 6,62 ms |
| legge | 26,58 ms | 4,88 ms |
| abrogato | 5,76 ms | 1,39 ms |

Le risposte coincidono con e senza filtro. Le identità ottenute dai Markdown e
dall'indice coincidono per tutti gli atti, con mediane su cinque prove di 98,7 e
3,66 ms. Con due processi di lavoro, gli hash di archivio Markdown, JSONL,
Parquet e metadati coincidono fra le due generazioni. Cambia il file SQLite.

## Benchmark E5

Ho eseguito il [benchmark del progetto](../docs/data-and-retrieval.md#valutazione-riproducibile)
con `intfloat/multilingual-e5-small` alla revisione
`614241f622f53c4eeff9890bdc4f31cfecc418b3`, CPU, due thread del modello,
un thread OpenBLAS, 384 dimensioni e 1.000 caratteri per passaggio.
Il campione contiene 385 atti, 1.800 passaggi e 56 domande, di cui 51 con risposta.
I tempi comprendono una valutazione per versione sullo stesso indice già popolato.

| Modalità | Prima | Dopo |
| --- | ---: | ---: |
| Semantica con caricamento del modello | 160,48 s | 3,39 s |
| Semantica con modello in memoria | 7,51 s | 2,38 s |
| Ibrida con modello in memoria | 1,81 s | 1,12 s |
| Testuale | 78 ms | 38 ms |

Esclusi i tempi, i risultati coincidono per ogni modalità, compresi identificativi,
ordine e similarità. Nella modalità semantica il recall a 10 resta 1,00 e il
rango reciproco medio resta 0,9673. I tempi per domanda nei gruppi rappresentano
la media del gruppo. La generazione iniziale dei vettori è esclusa.

## Cronologia e riparazione degli archivi

| Operazione | Prima | Dopo |
| --- | ---: | ---: |
| Git, 400 revisioni su 40 date | 10,44 s | 1,49 s |
| Gazzetta con collegamenti espliciti | 5,72 s | 68 ms |
| Gazzetta con archivio storico senza collegamenti | 5,49 s | 73 ms |
| EUR-Lex con 15.000 file mancanti | 548 ms | 333 ms |

Per Git ho usato un repository temporaneo con 19.105 percorsi e 400 testi reali
assegnati a date di prova. L'hash dell'ultimo commit coincide in tutte e tre le coppie
di esecuzioni. Per la Gazzetta ho simulato 2.000 XML mancanti e 4.000 fascicoli.
Dopo la verifica le righe degli atti e dei fascicoli coincidono. Le mediane sono su
tre prove per Git e Gazzetta e cinque per EUR-Lex. Sono misure locali del lavoro
di riparazione su dati di prova, senza richieste ai siti delle fonti.
