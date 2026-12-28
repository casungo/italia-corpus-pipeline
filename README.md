# Italia Corpus

**Italian law as Git history.** La pipeline trasforma gli atti di Normattiva in
Markdown e ricostruisce le modifiche nel tempo. Puoi leggere i testi e confrontare
le versioni direttamente in [Italia Corpus](https://github.com/casungo/italia-corpus).

## Perché un fork

Ho fatto questo fork di [ahmeabd/italia-corpus-script](https://github.com/ahmeabd/italia-corpus-script)
perché l’idea di seguire le leggi con Git era buona, ma non mi piaceva come veniva
gestito il progetto originario né l’affidabilità dei controlli. Ho ricostruito la
pipeline per bloccare le pubblicazioni che non superano i controlli, verificare
le date e i testi della cronologia e conservare più fonti con la loro provenienza.

## Cosa produce

- **Normattiva.** Il ramo `main` contiene uno snapshot con un file per atto,
  frontmatter v4, indici e manifest. Se una collezione perde copertura, il manifest
  indica in `fallbacks` quali testi provengono dallo snapshot precedente. Con
  `NORMATTIVA_OPENDATA_CATALOG=1` il catalogo OpenData integra le leggi ordinarie e
  i decreti-legge convertiti fuori dalle collezioni predefinite. Errori di
  conversione o regressioni complessive senza un’eccezione valida fermano la pubblicazione.
- **Cronologia verificata.** Il ramo [history](https://github.com/casungo/italia-corpus/tree/history)
  parte dai testi documentati al 1° gennaio 1970 e arriva al 2026. Le date dei commit
  seguono la pubblicazione degli originali e la decorrenza delle versioni successive.
  La copertura dipende dalle versioni disponibili nelle fonti.
- **Gazzetta Ufficiale.** L’archivio testuale raccoglie Serie Generale (`sg`) dal
  1986, Corte costituzionale (`s1`) dal 1956, Regioni (`s3`) dal 1988 e gli atti
  normativi numerati della Serie Generale (`atto-serie_generale-originario`) dal
  1861 (la serie Unione europea `s2` su GU è solo grafica; la normativa UE è in
  `eurlex`). La raccolta riprende dal punto salvato in SQLite.
- **EUR-Lex.** Da CELLAR arrivano regolamenti (`R`), direttive (`L`), decisioni (`D`)
  e trattati consolidati (`T`) in italiano, in versione consolidata o pubblicata nella
  Gazzetta ufficiale dell’Unione europea, inclusi considerando e allegati.

Su [Hugging Face](https://huggingface.co/datasets/casungo/italia-corpus) le configurazioni
`normattiva`, `gazzetta` ed `eurlex` offrono documenti e passaggi in Parquet.
L’esportazione della Gazzetta usa `normattiva-identities.json` per collegare gli
atti corrispondenti allo snapshot Normattiva. Le tre fonti si aggiornano separatamente.

## Consultare i testi in locale

Con Python 3.13 o successivo, dalla radice di questo repository:

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install -e .
italia-corpus download
italia-corpus verify
italia-corpus get --urn 'urn:nir:stato:costituzione'
italia-corpus search 'protezione dati' --vigente-al 2024-01-01
```

Per costruire un indice da uno snapshot Git locale e fare ricerca semantica,
installa le dipendenze opzionali. Il primo avvio scarica il modello.

```sh
python -m pip install -e '.[retrieval]'
italia-corpus prepare ../italia-corpus ./data/dataset
italia-corpus embed --database ./data/dataset/search.sqlite --model intfloat/multilingual-e5-small
italia-corpus retrieve 'termini del procedimento amministrativo' --database ./data/dataset/search.sqlite
```

## Eseguire la pipeline con Docker Compose

Copia `.env.example` in `.env` e configura le directory persistenti dei tre servizi.
Con `PUBLISH_TARGET=local` e `PUBLISH_HISTORY=0` puoi provare la pipeline in locale.
Lascia vuote le credenziali di Hugging Face. Per avviare anche gli archivi opzionali:

```sh
docker compose --profile gazzetta --profile eurlex up -d --build
docker compose logs -f normattiva
```

Per preparare e verificare i Parquet senza caricarli, usa una directory vuota:

```sh
italia-corpus publish-hf ./data/export --normattiva ../italia-corpus --dry-run
```

Il codice è distribuito con [licenza MIT](LICENSE). I testi sono rielaborazioni
informative non ufficiali. Ogni esportazione include le condizioni delle fonti
in `SOURCE_CONDITIONS.md`.
