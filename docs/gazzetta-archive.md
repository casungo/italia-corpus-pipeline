# Archivio persistente della Gazzetta Ufficiale

Il raccoglitore conserva le pubblicazioni originali. Non pubblica, non modifica il servizio
Normattiva e non presenta fascicoli storici come norme oggi vigenti.

## Copertura scoperta sul sito

Le pagine ufficiali [consultazione](https://www.gazzettaufficiale.it/homePostLogin) e
[archivi tematici](https://www.gazzettaufficiale.it/homeArchivi) espongono 21 ricerche per anno,
più la ricerca degli atti normativi numerati in versione originaria dal 1861.
Le copie firmate `.p7m` sono escluse dai download.
Gli anni vengono letti dalle opzioni dei moduli, senza presumere disponibilità uniforme.
Verifica iniziale del 23 ottobre 2026:

| Archivio | PDF | Testo per singolo atto |
|---|---|---|
| Serie Generale | dal 1986 | dal 1986 |
| Corte costituzionale | dal 1986; edizione speciale 1956–1985 | dal 1956 |
| Unione europea | dal 1986; CEE 1985 | dal 1986 |
| Regioni | dal 1986 | dal 1988 |
| Concorsi | dal 1988 | dal 1999 |
| Contratti pubblici | dal 2007 | dal 2007 |
| Parte II | dal 1986 | dal 1990 |
| Gazzetta storica, tre archivi del periodo 1861–1946 | 1861–1946 | non dedotto dai PDF |
| Repubblica Parte I | 1946–1985 | non dedotto dai PDF |
| Raccolta ufficiale degli atti normativi (RUAN) | 1861–2022 nell'elenco verificato | distinto dall'archivio dei fascicoli |
| Atti normativi numerati originali | già preservati nei fascicoli/volumi disponibili | ricerca dedicata dal 1861 |

Questa tabella descrive ciò che il sito permette di cercare, **non gli anni già scaricati**.
I cataloghi annuali includono fascicoli e supplementi; i collegamenti alle copie firmate
vengono ignorati. I file firmati già acquisiti prima di questa scelta rimangono conservati,
ma non bloccano il completamento delle finestre.
Per RUAN vengono mantenuti distinti volumi ed edizioni. I testi della Gazzetta sono originali;
i codici vigenti collegati dalle aree tematiche non diventano un secondo consolidamento automatico.
Le altre raccolte tematiche non sono ancora percorse sistematicamente: l'archivio dei fascicoli
è la fonte primaria per preservare quanto vi è pubblicato.

## Acquisizione e ripresa

Su Linux, con le dipendenze ordinarie del progetto:

```bash
italia-corpus gazzetta-archive /percorso/persistente/gazzetta
```

L'intervallo predefinito va dal 1861 all'anno corrente. Il lavoro conserva prima i fascicoli
PDF di **tutti gli anni**, dai recenti agli antichi; solo dopo passa ai testi dei singoli atti.
La raccolta testuale segue anche le pagine dei supplementi collegate dal sommario.
Una sola acquisizione può usare la stessa directory: un lock impedisce duplicati concorrenti.

```bash
# Prova limitata: due pubblicazioni, senza dichiarare completo l'anno.
italia-corpus gazzetta-archive /percorso/gazzetta --since-year 2026 --max-downloads 2

# Solo fascicoli, senza richieste per ogni articolo.
italia-corpus gazzetta-archive /percorso/gazzetta --kinds pdf

# Un solo download PDF contemporaneo, per confrontare il tempo o ridurre il carico.
italia-corpus gazzetta-archive /percorso/gazzetta --pdf-workers 1

# Ricontrollo esplicito degli hash dei file binari e recupero di quelli danneggiati/mancanti.
italia-corpus gazzetta-archive /percorso/gazzetta --verify
```

`--sources` restringe la raccolta agli identificativi in `sources.json`; `--until-year`
permette di lavorare su un intervallo storico. `--max-downloads` conta pubblicazioni:
per la modalità testuale una pubblicazione comporta l'acquisizione dei suoi singoli atti.

I PDF vengono scaricati con due thread e sessioni HTTP separate. Le nuove richieste PDF
sono distanziate di almeno un secondo complessivamente; errori di servizio e problemi di
connessione aumentano l'attesa condivisa, rispettando anche `Retry-After`. I retry passano
attraverso lo stesso limite. Il catalogo e i testi dei singoli atti restano sequenziali.
SQLite viene aggiornato solo dal thread principale, con checkpoint dopo ogni risultato.
Un nuovo download occupa lo slot lasciato da quello completato, senza attendere gli altri;
le richieste in corso non superano il numero di thread. `--pdf-workers` accetta 1, 2 o 4,
con valore predefinito 2. In caso di arresto, un PDF finale scritto atomicamente ma non
ancora registrato in SQLite viene controllato e riusato, senza scaricarlo di nuovo.
I PDF vengono scritti
in streaming su `.partial` e spostati al percorso finale solo a scaricamento concluso.
Ogni file binario ha checksum e dimensione. Un PDF deve avere intestazione e terminatore
riconoscibili; ciò non certifica la correttezza di tutte le pagine. Non vengono scaricate buste `.p7m`. Sono previsti un limite di 1 GiB per file
e un arresto con meno di 20 GiB liberi, senza cancellare materiale.

Una risposta di blocco del sito, anche con HTTP 200, non viene scambiata per un documento.
Un redirect alla pagina ufficiale `/gazzetta/pdf/notFound` marca il PDF come `missing`,
anche se la destinazione del redirect usa HTTP. La pagina non viene scaricata. Una
risposta HTTP 400 durante l'acquisizione di un singolo atto marca l'atto come `missing`,
salvo che la risposta mostri una pagina di blocco. Il fascicolo testuale con atti mancanti
rimane `partial`. SQLite conserva gli errori per URL e il riepilogo conta le pubblicazioni
e gli atti per stato. Il raccoglitore prosegue con le altre pubblicazioni e finestre
e riprova gli elementi mancanti al prossimo avvio.

Il processo si ferma in caso di errori di servizio dopo i tentativi previsti, problemi di
connessione, redirect verso host non ufficiali o pagine di blocco. Un nuovo avvio riprende
dai checkpoint.
Il comando termina con codice di errore quando ci sono finestre parziali o fallite.

## Container persistente separato

Per eseguire backfill e aggiornamenti incrementali in modo continuativo senza toccare il container
Normattiva, `compose.yaml` include il servizio dedicato `gazzetta-archive` (profilo `gazzetta`),
senza secret GitHub/Hugging Face:

```bash
docker compose --profile gazzetta up -d --build gazzetta-archive
docker compose logs -f gazzetta-archive
```

Impostando `COMPOSE_PROFILES=gazzetta` e `GAZZETTA_ARCHIVE_DATA_DIR=/percorso/gazzetta` in `.env`,
`docker compose up -d` avvia entrambi i container separati. Durante il backfill, in caso di
interruzione per errori temporanei del sito, il loop riprende dai checkpoint SQLite dopo
`GAZZETTA_RETRY_DELAY_SECONDS` (default 900 s); a backfill concluso ricontrolla ogni
`GAZZETTA_CHECK_INTERVAL_SECONDS` (default 86400 s, o secondo `GAZZETTA_RUN_AT` /
`GAZZETTA_RUN_DAYS`). `GAZZETTA_FORCE_IPV4=1` abilita il workaround IPv4 nel processo Python.

## Incrementale e RSS

Gli RSS ufficiali sono `/rss/SG`, `/rss/S1`, `/rss/S2`, `/rss/S3`, `/rss/S4`, `/rss/S5`,
`/rss/P2`. Contengono il sommario dell'ultima uscita della serie, non l'intero storico.
Il raccoglitore conserva gli ultimi segnali in `rss.json`, ma verifica anche il catalogo:
un'interruzione più lunga di una pubblicazione non deve lasciare un buco.

Gli anni storici completati vengono riusati; l'anno corrente viene ricontrollato e i file
già acquisiti non vengono riscaricati. I moduli di ricerca e le pagine iniziali hanno cache
di un giorno. La verifica ordinaria dei file già presenti usa dimensione e presenza;
`--verify` esegue l'audit completo degli hash binari. L'audit non riparsa i PDF e non
verifica automaticamente tutte le risorse degli atti XML.

Gli anni storici completati non vengono interrogati di nuovo automaticamente: eventuali
integrazioni retroattive del sito richiedono riaprire le finestre interessate e invalidare
la relativa risposta di ricerca nella cache. Non è ancora implementato un comando dedicato
per questa operazione. La prima acquisizione non viene confusa con un archivio già completo.

### Risoluzione DNS del job su casungoServer

Il 26 ottobre 2026 la risoluzione AAAA tramite il DNS locale ha restituito `SERVFAIL`
e due richieste ordinarie sono scadute dopo 20 secondi prima di connettersi. La richiesta
allo stesso RSS via IPv4 ha impiegato circa 0,17 secondi. Il job operativo `run-archive.py`
usa quindi IPv4 nel solo processo Python, mantenendo risoluzione DNS dei record A,
verifica TLS e hostname originali; non modifica il resolver del sistema né fissa un IP.
Questo rimedio va rivalutato dopo la riparazione del resolver AAAA e dopo aggiornamenti
di urllib3, perché usa la sua impostazione di processo `connection.HAS_IPV6`.

La prova successiva ha salvato 16 PDF distinti, già inseriti nei checkpoint: circa 8,7 secondi
per otto PDF con due thread e 9,2 secondi con quattro. I lotti hanno dimensioni diverse,
quindi non dimostrano un fattore di accelerazione universale; indicano che due thread
raggiungono già circa una pubblicazione al secondo nel campione. Il job mantiene due thread.

## File e controlli

- `sources.json`: ricerche ufficiali e anni disponibili.
- `archive.sqlite`: tutte le finestre richieste per anno e fonte (anche quelle ancora
  in coda), pubblicazioni, appartenenze, singoli atti ed errori.
- `archive-progress.json`: PID e finestra attiva, aggiornati durante il lavoro.
- `archive-status.json`: riepilogo dell'ultima esecuzione conclusa.
- `publications/`: fascicoli e volumi, con nome derivato dall'URL e formato conservato.
- `xml/`, `assets/`, `http/`: atti strutturati, allegati e risposte sorgenti.
- `SOURCE_CONDITIONS.md`: condizioni e attribuzioni delle fonti.

Esempio di controllo in sola lettura:

```bash
sqlite3 /percorso/gazzetta/archive.sqlite \
  'SELECT kind,status,count(*),sum(bytes) FROM publications GROUP BY kind,status;'
```

I PDF dei fascicoli non sono ancora trasformati in articoli ricercabili né sottoposti a OCR.
I testi dei singoli atti usano il parser della Gazzetta, registrando sezioni vuote e allegati
privi di testo. Un allegato PDF che il parser non riesce a leggere viene conservato con
checksum, `text_status=unreadable_pdf`, motivo dell'errore e `text_complete=false` sull'atto;
non viene scambiato per un testo completo e non blocca da solo l'acquisizione degli altri atti.
Archiviare un originale, estrarne fedelmente il contenuto, consolidare una
norma e pubblicare un dataset sono quattro passaggi distinti.

La ricerca degli atti numerati limita a 500 i risultati consultabili. Il raccoglitore divide
gli intervalli più grandi, percorre le pagine ripetendo gli stessi filtri in POST e verifica
che il numero di URL distinti coincida con il totale dichiarato. Mantiene una sessione
inizializzata sul modulo ufficiale; le pagine successive non dipendono da filtri impliciti
di una sessione precedente. Intervalli con oltre 500 atti nello stesso giorno vengono
segnalati come incompleti, senza dichiarare una copertura che il sito non ha restituito.
