# Censimento Tecnico delle Banche Dati Legislative Regionali e delle Province Autonome

Prima rilevazione il 29 dicembre 2026, aggiornata il 30 dicembre per la seconda fase.
Ambito: 20 Regioni + 2 Province autonome (22 giurisdizioni) + aggregatori nazionali.
Vincolo di raccolta: solo fonti testuali strutturate (Akoma Ntoso, XML, JSON, CSV, HTML, TXT); nessun PDF/OCR; rispetto stretto di `robots.txt`, WAF, TLS e rate limit.

---

## 1. Sintesi esecutiva

Il 30 dicembre 2026 risultano registrate 14 giurisdizioni. Le prove hanno riguardato i cataloghi 2024 e 2025, il primo e l’ultimo risultato del 2025 e un testo dell’anno iniziale per ciascuno degli otto nuovi adattatori. La verifica non copre tutte le annate. La tabella comparativa della sezione 3 conserva la fotografia del 29 dicembre.

### Verifica del 30 dicembre 2026

Le richieste di prova hanno mantenuto attiva la verifica TLS, con almeno un secondo fra le richieste successive allo stesso portale. Abruzzo pubblica il catalogo su HTTP. Nessuno degli otto portali dichiara una licenza aperta per il testo HTML verificato. Il CSV pugliese su `dati.gov.it` ha licenza CC BY 4.0 e rinvia al BURP in PDF. L’adattatore usa solo Bussola Normativa.

| Giurisdizione | Adattatore | Anno iniziale | Leggi 2025 rilevate | Verifica del catalogo e del testo (HTTP 200) | `robots.txt` |
| --- | --- | --- | --- | --- | --- |
| `umbria` | `alumbria_html` | 1971 | 11 | POST annuale su `leggi.alumbria.it/leggi_02.php`, lista unica. Sia `atto.php` sia `mostra_atto_stampabile.php` espongono blocchi NIR `div.articolo`. | 404 |
| `friuli-venezia-giulia` | `lexview_html` | 1964 | 20 | L’indice cronologico di Fonti normative porta a `Lista.aspx?ANN=2025&TIP=1&fx=1`. Postback ogni 10 risultati. Il testo coordinato è in `xmlLex.aspx` con `db=DBC`. La vecchia ricerca LexView restituiva zero risultati. | 404 |
| `lazio` | `lazio_html` | 1971 | 21 | Ricerca per `annoLegge`, poi `pg`. Il testo è in `#contenuto_legge`, con un eventuale sommario prima degli articoli. | 200, percorsi delle leggi consentiti |
| `sardegna` | `sardegna_akn` | 1949 | 36 | L’applicazione usa `/regional-laws/front-office/search` con `year`, `page`, `size` e `actType=LEGGE_REGIONALE`. L’endpoint `/{id}/rendering` restituisce HTML con elementi Akoma Ntoso. | 200, HTML della home |
| `puglia` | `bussola_html` | 1972 | 20 | `RicercaSemplice.aspx` offre gli anni dal 1972. Postback su `RisultatiRicerca.aspx`, poi `LeggeNavscroll.aspx?id=…`. Esclusi i regolamenti. | 404 |
| `campania` | `campania_html` | 1971 | 34 | La home imposta la sessione. POST su `_searchCompute.php` per anno, massimo 99 risultati per pagina. Il testo di `item.php` è in `#document`. | 200, percorsi usati consentiti |
| `abruzzo` | `affassweb_html` | 1972 | 36 | L’indice `Cronologico/Indice.asp` inizia nel 1972. La pagina annuale indica il testo nel parametro `passo`. Il file HTM contiene gli articoli oppure rimanda a `Articolato.asp`. | 200, consente `/leggi_tv/` |
| `basilicata` | `atticonsiglio_html` | 1971 | 57 | `AD_Elenco_Leggi` usa postback da 30 risultati. La selezione restituisce HTML Word in `MainContent_LblLegge`. Prima di accettare il testo si controllano data e numero. | 404 |

I conteggi indicano le leggi individuate nel catalogo, senza attestare la completezza dei testi o degli allegati. Per le leggi più vecchie i portali possono offrire solo la versione originaria.

- **Demetra**. Le 32 schede con corpo vuoto indicano tutte «Documento abrogato». Il link «Testo orig.» ha restituito 29 testi, con 515 articoli estratti. L’archivio mantiene `abrogato` e assegna al testo la priorità `regional_original`. Per le leggi 16/2013 e 15/2011 il percorso `dl` è vuoto. Per la legge 10/2014 il portale risponde «Documento non trovato». La scheda 4/2020 restituisce ancora HTTP 500.
- **Toscana**. Le leggi 45/2019, 27/2019 e 23/2017 restituiscono HTTP 200 con «caricamento del documento fallito». Il quarto record è il repertorio `altrefonti` 66/2010, con link PDF e RTF e senza articoli HTML. Le schede prive di testo riconosciute restano nel database con stato `metadata_only`, escluse dai testi completi e riprovabili. La sincronizzazione resta parziale. Un errore HTTP resta un errore di acquisizione.
- **Liguria**. GET `https://lrv.regione.liguria.it/robots.txt` restituisce **HTTP 403 Forbidden**, 199 byte HTML e nessuna direttiva leggibile. Rimane da chiarire la policy prima di una raccolta massiva.
- **Bolzano**. Entrambi i domini LexBrowser rispondono 200 a `robots.txt` con `Allow: /`. La home restituisce HTTP 200 e «Dienst nicht verfügbar – Servizio non disponibile».
- **Marche**. Sia `www.norme.marche.it` sia `www.consiglio.marche.it` falliscono la verifica TLS su `robots.txt` e sul portale con `unable to get local issuer certificate`. Nessun testo acquisito.

---

## 2. Verifica aggregatori nazionali

| Aggregatore | URL verificato | Stato HTTP | Copertura | Dati bulk / API / Formati | Licenza e limiti |
| --- | --- | --- | --- | --- | --- |
| **Normattiva – Motore Federato Regionale (MFR)** | `https://www.normattiva.it/mfr/` | 200 | Tutte le 22 giurisdizioni presenti nell'indice federato (cooperazione applicativa con la Conferenza delle Assemblee) | **Solo interfaccia web** (`POST /mfr/ricerca/semplice/1` con sessione `jsessionid`). **Non** incluso nelle API open data di `dati.normattiva.it` (che coprono solo gli atti statali). | Aggrega metadati e testi dai server regionali tramite feed XML standard (`<LEGGI>`), ma non espone dump bulk pubblici. Utile come mappa dei feed regionali (molte regioni espongono pubblicamente il proprio file `normattiva.xml` o equivalente su `dati.gov.it`). |
| **Conferenza dei Presidenti delle Assemblee legislative** | `https://www.parlamentiregionali.it/` | 200 | Coordinamento istituzionale delle 22 Assemblee | Nessun dataset bulk di testi normativi; rinvia a Normattiva MFR e ai singoli portali regionali. | Uso informativo istituzionale. |
| **ISSiRFA – CNR** | `https://www.issirfa.cnr.it/` | 200 | Osservatorio scientifico su regionalismo, contenzioso costituzionale e rapporti Stato-Regioni | Nessun corpus bulk XML/JSON di leggi regionali; pubblica studi, rapporti e schede di monitoraggio. | Ricerca scientifica; non sostituisce le fonti normative primarie. |
| **Senato della Repubblica** | `https://www.senato.it/` | 200 | Documentazione parlamentare e collegamento a Normattiva MFR | Nessun dump bulk separato per le leggi regionali. | Rinvia ai portali regionali e a Normattiva. |
| **OpenLegis** | `https://www.openlegis.it/` | 200 | Progetto civico su normativa statale (Akoma Ntoso / Normattiva) | Non distribuisce un corpus bulk delle leggi regionali italiane. | Non utilizzabile come fonte primaria per Fase 3. |

**Esito aggregatori**: non esiste oggi un dump bulk pubblico nazionale unificato delle 22 giurisdizioni. Tuttavia, lo **schema XML del Motore Federato Regionale** (`<LEGGI><LEGGE><DATAINS><TIPO><TESTO><NUMERO><DATA><TITOLO><URNPAGINA><URNTESTO>`) è pubblicato apertamente su `dati.gov.it` da diverse regioni/province (Trento, Calabria, Piemonte, Marche, Lombardia in variante Socrata), offrendo un punto d'ingresso standardizzato per l'ingestione.

---

## 3. Tabella comparativa delle 22 giurisdizioni

Legenda colonne:
- **Consolidati**: `Sì` (testi vigenti/coordinati), `Parziale`, `No` (solo originario).
- **Pre-1988**: copertura anteriore al 1988 verificata.
- **Priorità**: `Pilota`, `Wave 2`, `Wave 3 / fallback s3`.

| # | Giurisdizione | Portale normativo (piattaforma) | Portale BUR (testo vs PDF) | Consolidati | Copertura (pre-1988) | Formati disponibili | Open Data / API / `dati.gov.it` | Bilinguismo | Licenza / riuso | Accessibilità tecnica (probe HTTP, `robots.txt`, blocchi, URN) | Priorità |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | **Abruzzo** | `http://www2.consiglio.regione.abruzzo.it/affassweb/leggi-provvedimenti.asp` (Affassweb / IIS 6 legacy) | `https://bura.regione.abruzzo.it/` (200; PDF) | Parziale | Dal 1971 (Sì) | HTML, PDF | Nessun dataset leggi su `dati.gov.it` | No | Non dichiarata | `affassweb` HTTP 200 (solo HTTP); vecchio `/leggi_tv/abruzzo_lr/` HTTP 403; `regione.abruzzo.it` TLS chain rotta. No URN NIR. | Wave 3 / fallback s3 |
| 2 | **Basilicata** | `https://atticonsiglio.consiglio.basilicata.it/` (Portale Atti Consiglio) | `https://www.regione.basilicata.it/` (BUR online; PDF) | Parziale | Dal 1971 (Sì) | HTML, PDF | Nessun dataset leggi su `dati.gov.it` | No | Non dichiarata | `atticonsiglio` HTTP 200; `/leggi/` 404; `bur.regione.basilicata.it` DNS NXDOMAIN. Interfaccia web senza API documentata. | Wave 3 / fallback s3 |
| 3 | **Calabria** | `https://www.consiglioregionale.calabria.it/portale` (BDF – Banca Dati Leggi) | `https://burc.regione.calabria.it/home.jsp` (200; PDF) | Sì | **1971–2026** Leg. I–XIII (Sì) | **XML (catalogo), TXT (full-text), HTML, PDF** | **Sì (`dati.gov.it`)**: 13 dataset XML `bdf/api/CTG?Legislatura=1..13` + `bdf/api/BDF?numero=N&anno=Y&tipo=TXT` | No | **CC BY 4.0** | HTTP 200 su catalogo XML e full-text TXT; IIS 10; `robots.txt` non blocca `/bdf/`. Nessun WAF. | **Pilota** |
| 4 | **Campania** | `https://www.regione.campania.it/normativa/` (Portale Normativa Campania) | `https://burc.regione.campania.it/eBurcWeb/` (200; PDF) | Parziale | Dal 1971 (Sì) | HTML, RSS, PDF | Su `dati.gov.it` solo dataset tematici (es. L.R. 7/2012), non il corpus leggi | No | Non dichiarata (sito istituzionale) | `regione.campania.it/normativa/` HTTP 200 (HTML server-side); `consiglio.regione.campania.it` errore TLS (`TLSV1_UNRECOGNIZED_NAME`). | Wave 2 |
| 5 | **Emilia-Romagna** | `https://demetra.regione.emilia-romagna.it/al/` (**Demetra**) | `https://bur.regione.emilia-romagna.it/ricerca` (200; HTML/PDF con URN NIR) | Sì (multivigente) | **1971–2026** (Sì) | **HTML strutturato**, RTF, PDF (modello XML interno NIR/AKN) | Nessun dump bulk leggi su `dati.gov.it`; navigazione strutturata per URN `er:assemblealegislativa:legge:YYYY;N` | No | Riproduzione libera con attribuzione (uso informativo) | HTTP 200; lista paginata `form/?urn=er:assemblealegislativa:arealeggi` (200); `robots.txt` restituisce HTML fallback; URN proprietario + NIR su BUR. | Wave 2 |
| 6 | **Friuli-Venezia Giulia** | `https://lexview-int.regione.fvg.it/Lexview/` (**LexView**) | `https://www.regione.fvg.it/` (BUR; `bur.regione.fvg.it` risponde "Sito non definito") | Sì (multivigente) | Dal 1964 (Sì) | HTML (servlet), PDF | Nessun dataset leggi su `dati.gov.it` | Minoranze tutelate (sloveno/friulano/tedesco in atti specifici; corpus primario IT) | Non dichiarata | `Lexview/servlet/LexviewStart` HTTP 200; redirect JS da `index.html`; `robots.txt` 404. Nessun WAF rilevato. | Wave 2 |
| 7 | **Lazio** | `https://www.consiglio.regione.lazio.it/?vw=leggiregionali&sv=vigente` (Portale CRL) | `https://www.regione.lazio.it/bur/?vw=ultimibur` (200; PDF) | Sì (testo coordinato) | Dal 1971 (Sì) | HTML, PDF | Nessun dataset leggi su `dati.gov.it` | No | Non dichiarata | HTTP 200 (nginx); `robots.txt` 200 (vieta solo `/binary/.../tbl_lavori_aula_*`, consente pagine leggi). `burl.regione.lazio.it` NXDOMAIN. | Wave 2 |
| 8 | **Liguria** | `https://lrv.regione.liguria.it/liguriass_prod/` (Raccolta Normativa – motore condiviso con Toscana) | `https://www.burl.it/` (TLS err; PDF) | Sì (multivigente) | Dal 1971 (Sì) | **Akoma Ntoso 2.0 (`.akm`)**, HTML, RTF, PDF | Nessun dump su `dati.gov.it`, ma download diretto `class/download_doc.php?id=<uuid>&ext=akm` | No | Non dichiarata | HTTP 200 su portale e `.akm`; URN:NIR nativo (`urn:nir:regione.liguria:legge:...`). **Nota**: `robots.txt` risponde HTTP 403 (verificare policy prima di crawling massivo). | Wave 2 |
| 9 | **Lombardia** | `https://normelombardia.consiglio.regione.lombardia.it/` (**NormeLombardia**) | `https://www.consultazioniburl.servizirl.it/` (200; PDF) | Sì (multivigente) | **1971–2026** (2.692 atti; Sì) | **JSON/CSV/RDF (catalogo)**; **XML, HTML, TXT** sui link (ma bloccati da WAF) | **Sì (`dati.lombardia.it` / `dati.gov.it`)**: Socrata API `resource/abjw-hhay.json` (aggiornato 2026-12-17) | No | **CC0 1.0** (su catalogo Open Data) | Catalogo Socrata HTTP 200; **BLOCCO WAF**: `normelombardia` restituisce `Request Rejected` (F5 BIG-IP ASM) sia su HTTP che HTTPS (`xmain_xml.aspx`). | Wave 3 / fallback s3 *(finché WAF blocca)* |
| 10 | **Marche** | `https://www.norme.marche.it/` / `https://www.consiglio.marche.it/banche_dati_e_documentazione/leggi/` (**NormeMarche**) | `https://www.regione.marche.it/Entra-in-Regione/Bollettino-Ufficiale` (200; PDF) | Sì | **1971–2026** (2.317 atti; Sì) | **XML, CSV (catalogo)**; HTML (dettaglio, ma TLS rotto) | **Sì (`dati.gov.it` / `dati.regione.marche.it`)**: `catalogorm.xml` e `catalogorm.csv` | No | **CC BY 4.0** | `dati.regione.marche.it` HTTP 200; **BLOCCO TLS**: sia `www.norme.marche.it` sia `www.consiglio.marche.it` falliscono la verifica TLS (`unable to get local issuer certificate`). | Wave 2 *(se risolto TLS/CA)* |
| 11 | **Molise** | `https://consiglio.regione.molise.it/` (Portale CRM) | `https://burm.regione.molise.it/login` (200; **richiede login**, PDF) | Parziale | Dal 1970 (Sì) | HTML/PDF (banca dati discontinua) | Nessun dataset leggi su `dati.gov.it` | No | Non dichiarata | Portale principale HTTP 200 (Apache), ma privo di endpoint strutturato diretto per le leggi; BURM dietro login. | Wave 3 / fallback s3 |
| 12 | **Piemonte** | `https://arianna.cr.piemonte.it/` (**Arianna**) | `https://www.regione.piemonte.it/governo/bollettino/` (200; HTML/PDF) | Sì (multivigente) | **1971–2026** (1.283 atti; Sì) | **CSV (catalogo), TXT (REST), HTML (URN:NIR)** | **Sì (`dati.gov.it`)**: `api.smartdatanet.it/api/Arianna_17116/download/17116/all` + `http://serviziweb.csi.it/normacatsrvrest/rest/normacat/testo` | No | **CC BY 4.0** | Arianna HTTP 200; URN:NIR nativo; `robots.txt` consente `/iterlegcoordweb/`. REST `serviziweb.csi.it` funziona in HTTP 200 (HTTPS ha hostname mismatch). | **Pilota** |
| 13 | **Puglia** | `https://bussolanormativa.consiglio.puglia.it/` (**Bussola Normativa**) | `https://burp.regione.puglia.it/` (200; PDF) | Sì (coordinato) | Dal 1971 (Sì) | HTML strutturato, riferimenti XML/NIR, PDF | Su `dati.gov.it` solo CSV annuale metadati con link PDF BURP (`leggi-regionali-puglia-2025`, CC BY 4.0) | No | **CC BY 4.0** (dataset CSV); non dichiarata sul portale | HTTP 200 (IIS 8.5, ASP.NET WebForms); `robots.txt` 404. Richiede gestione postback ASP.NET o mappatura URL dettagli. | Wave 2 |
| 14 | **Sardegna** | `https://leggiregionali.regione.sardegna.it/` (Banca dati Leggi Regionali RAS) | `https://buras.regione.sardegna.it/` (200; PDF) | Sì (vigente e storico) | Dal 1949 (Sì) | HTML, PDF | Nessun dataset leggi su `dati.gov.it` | No (testi ufficiali IT) | Non dichiarata | HTTP 200; `robots.txt` restituisce HTML della home. Nessun WAF rilevato. | Wave 2 |
| 15 | **Sicilia** | `https://www.ars.sicilia.it/` / `https://w3.ars.sicilia.it/` (ARS – Banche Dati) | `http://www.gurs.regione.sicilia.it/` (200 solo HTTP; HTTPS timeout; PDF digitale dal 2026) | Parziale | Dal 1947 (Sì) | HTML, PDF | Nessun dataset leggi su `dati.gov.it` | No | Non dichiarata | `ars.sicilia.it` e `w3.ars.sicilia.it` HTTP 200 (nginx), ma interfaccia banca dati non espone endpoint REST/XML pubblici; GURS lento/timeout su HTTPS. | Wave 3 / fallback s3 |
| 16 | **Toscana** | `https://raccoltanormativa.consiglio.regione.toscana.it/` (**Raccolta Normativa**) | `https://www301.regione.toscana.it/bancadati/BURTRT/` (200; PDF/HTML) | Sì (multivigente) | Dal 1971 (Sì) | **Akoma Ntoso 2.0 (`.akm`)**, HTML, RTF, PDF | Nessun dump bulk su `dati.gov.it`, ma download diretto **Akoma Ntoso** `class/download_doc.php?id=<uuid>&ext=akm` | No | Riproduzione libera con attribuzione (uso informativo) | HTTP 200; URN:NIR nativo (`urn:nir:regione.toscana:legge:...`); `robots.txt` 404; nessun WAF. Form di ricerca `home/getSearch?id_wgt=adv`. | **Pilota** |
| 17 | **Trentino-Alto Adige** | `https://www.regione.taa.it/Documenti/Atti-normativi` (Portale Regione TAA) | `https://bollettino.regione.taa.it/` (200; PDF bilingue) | Parziale | Dal 1948 (Sì) | HTML (schede), PDF | Nessun dataset leggi regionali su `dati.gov.it` (le leggi primarie sono quasi tutte provinciali TN/BZ) | **Sì (IT/DE)** | Non dichiarata | HTTP 200 su `Documenti/Atti-normativi` e `bollettino.regione.taa.it`; vecchi percorsi `/Temi/Legislazione` e `/bollettino-ufficiale/` HTTP 410 Gone. | Wave 3 / fallback s3 |
| 18 | **Umbria** | `https://leggi.alumbria.it/leggi_01.php` (Banca dati Leggi ALUmbria) | `https://bur.regione.umbria.it/` (200; PDF) | Sì | **1971–2026** (Sì) | HTML, PDF | Nessun dataset leggi su `dati.gov.it` | No | Non dichiarata | `leggi.alumbria.it` HTTP 200 (PHP classico con ricerca/autocomplete); `www.consiglio.regione.umbria.it` errore TLS hostname mismatch (`consiglio.regione.umbria.it` senza `www` risponde 200). | Wave 2 |
| 19 | **Valle d'Aosta** | `https://www.consiglio.vda.it/` (Consiglio della Valle – Leggi e regolamenti) | `https://www.regione.vda.it/affari_legislativi/bollettino_ufficiale/default_i.asp` (200; PDF bilingue) | Sì | Dal 1948 (Sì) | HTML, PDF | Nessun dataset leggi su `dati.gov.it` | **Sì (IT/FR)** | Non dichiarata | **BLOCCO TLS**: `www.consiglio.vda.it` fallisce verifica catena certificati (`unable to get local issuer certificate`); `consiglio.regione.vda.it` `No route to host`. BUR su `regione.vda.it` 200. | Wave 3 / fallback s3 |
| 20 | **Veneto** | `https://www.consiglioveneto.it/` (CRV – Leggi Regionali) | `https://bur.regione.veneto.it/BurvServices/pubblica/HomeConsultazione.aspx` (200; HTML/PDF) | Sì (su CRV) | Dal 1971 (Sì) | HTML, PDF | Nessun dataset leggi su `dati.gov.it` | No | Non dichiarata | **BLOCCO WAF**: `www.consiglioveneto.it` restituisce **HTTP 403** al probe standard. `bur.regione.veneto.it` risponde 200 (ASP.NET + analytics). | Wave 3 / fallback s3 |
| 21 | **P.A. di Bolzano** | `https://lexbrowser.provincia.bz.it/` / `https://lexbrowser.provinz.bz.it/` (**LexBrowser**) | Condiviso con Regione TAA (`https://bollettino.regione.taa.it/`; PDF bilingue) | Sì (vigenti) | Dal 1948 (Sì) | HTML, PDF (nessuna API/XML pubblica) | Nessun dataset leggi su `dati.gov.it` né su `dati.retecivica.bz.it` | **Sì (IT/DE, parziale Ladino)** | Non dichiarata | **INDISPONIBILE AL PROBE**: entrambi i domini LexBrowser restituiscono HTTP 200 con pagina `Dienst nicht verfügbar – Servizio non disponibile`. `consiglio-bz.org` risponde 200. | Wave 3 / fallback s3 |
| 22 | **P.A. di Trento** | `https://www.consiglio.provincia.tn.it/leggi-e-archivi/codice-provinciale/Pages/ricerca-codice-provinciale.aspx` (**Codice provinciale**) | Condiviso con Regione TAA (`https://bollettino.regione.taa.it/`) | Sì (vigenti + abrogati) | **1951–2026** (2.733 atti; Sì) | **XML (catalogo MFR), TXT (full-text), HTML** | **Sì (`dati.gov.it` / `dati.trentino.it`)**: `consiglio.provincia.tn.it/normattiva/normattiva.xml` (aggiornato quotidianamente) | No (corpus IT; tutela minoranze ladina/mòchena/cimbra in atti specifici) | **CC BY 4.0** | HTTP 200 su XML (1,59 MB) e su `/doc-txt/CLEX_*.TXT`; IIS 10; `robots.txt` consente `/normattiva/` e `/doc-txt/` (vieta solo `/doc/clex_*.pdf`). Nessun WAF. | **Pilota** |

---

## 4. Dettagli tecnici delle 4 giurisdizioni pilota consigliate per la Fase 3

### 4.1 Provincia autonoma di Trento (`Codice provinciale`) — Pilota #1
- **Perché**: qualità dei dati più alta dell'intero censimento; catalogo XML unico aggiornato ogni giorno, 2.733 atti dal 1951 (1.542 leggi provinciali + 1.191 regolamenti), licenza esplicita **CC BY 4.0**, pieno rispetto di `robots.txt`.
- **Endpoint catalogo verificato**:
  - `GET https://www.consiglio.provincia.tn.it/normattiva/normattiva.xml` (HTTP 200, `text/xml`, ~1,59 MB, `DATAULTIMAMODIFICA="2026-12-28T16:45:27"`).
- **Struttura record XML**:
  ```xml
  <LEGGE>
    <DATAINS>2027-01-01</DATAINS>
    <TIPO>rego</TIPO> <!-- valori: legger (1542), rego (1191) -->
    <TESTO>vigente</TESTO>
    <NUMERO>68</NUMERO>
    <DATA>2026-12-15</DATA>
    <TITOLO>Regolamento recante disposizioni...</TITOLO>
    <URNPAGINA>https://www.consiglio.provincia.tn.it/_layouts/15/dispatcher/doc_dispatcher.aspx?app=clex&amp;at_id=37357</URNPAGINA>
    <URNTESTO>https://www.consiglio.provincia.tn.it/doc-txt/CLEX_41114.TXT</URNTESTO>
  </LEGGE>
  ```
- **Endpoint full-text verificato**: `URNTESTO` (es. `https://www.consiglio.provincia.tn.it/doc-txt/CLEX_41114.TXT`, HTTP 200, `text/plain`, UTF-8, struttura pulita per articoli e commi).
- **Vincoli**: non scaricare i PDF in `/doc/clex_*.pdf` (vietati da `robots.txt`); applicare throttling gentile (es. 1–2 req/s) per i 2.733 file TXT.

### 4.2 Toscana (`Raccolta Normativa`) — Pilota #2 (standard Akoma Ntoso + effetto leva 3x)
- **Perché**: esportazione **nativa OASIS Akoma Ntoso 2.0 XML** con struttura semantica completa (metadati FRBR, articoli, commi, riferimenti, pubblicazione BUR). La Liguria espone lo stesso formato. Demetra richiede un parser HTML separato.
- **Endpoint verificati**:
  - Home / ricerca: `https://raccoltanormativa.consiglio.regione.toscana.it/` e form `home/getSearch?id_wgt=adv` (HTTP 200).
  - Scheda atto via URN:NIR: `https://raccoltanormativa.consiglio.regione.toscana.it/articolo?urndoc=urn:nir:regione.toscana:legge:2026-12-21;39` (HTTP 200, HTML strutturato + link al download `.akm`).
  - Download Akoma Ntoso diretto: `https://raccoltanormativa.consiglio.regione.toscana.it/class/download_doc.php?id=<uuid>&ext=akm` (HTTP 200, `application/xml`, root `<akomaNtoso xmlns="http://www.akomantoso.org/2.0">`).
- **Vincoli**: manca un catalogo bulk unico su `dati.gov.it`, quindi l'enumerazione va fatta interrogando `home/getSearch?id_wgt=adv` per anno/tipo e poi scaricando il singolo `.akm` dall'UUID presente nella pagina atto. `robots.txt` non presente (404): applicare rate limit conservativo (<= 1 req/s).

### 4.3 Calabria (`Consiglio regionale - BDF API`) — Pilota #3
- **Perché**: API REST/XML ufficiale censita su `dati.gov.it` con copertura integrale delle **13 legislature (1971–2026)**, testi vigenti e abrogati, endpoint full-text `text/plain` dedicato e licenza **CC BY 4.0**.
- **Endpoint catalogo verificati**:
  - `GET https://www.consiglioregionale.calabria.it/bdf/api/CTG?Legislatura={1..13}` (HTTP 200, `application/xml`, schema `<LEGGI>` identico a Trento — stesso parser XML!).
  - Esempio volumi verificati: Leg. I (1971–1975) = 80 leggi; Leg. XIII (2025–2026) = 50 leggi.
- **Endpoint full-text verificato**:
  - `GET https://www.consiglioregionale.calabria.it/bdf/api/BDF?numero={N}&anno={YYYY}&tipo=TXT` (HTTP 200, `text/plain`, UTF-8; nota: nel catalogo XML l'host è `http://www.consrc.it/bdf/api/BDF?...`, equivalente su HTTPS a `www.consiglioregionale.calabria.it`).
- **Vincoli**: `robots.txt` non blocca `/bdf/`; mantenere throttling gentile.

### 4.4 Piemonte (`Arianna`) — Pilota #4
- **Perché**: catalogo open data completo in CSV (**1.283 atti, 1971–2026**, leggi storiche/vigenti e regolamenti), licenza **CC BY 4.0**, URN:NIR standardizzati (`urn:nir:regione.piemonte:legge:YYYY;N`) e doppio canale per il full-text (HTML Arianna o REST plain-text).
- **Endpoint catalogo verificato**:
  - `GET https://api.smartdatanet.it/api/Arianna_17116/download/17116/all` (HTTP 200, `text/csv`, separatore `;`, colonne `DATAINS;DATAPUB;TIPO;TESTO;NUMERO;DATA;TITOLO;URNPAGINA;URNTESTO`).
- **Endpoint full-text verificati**:
  - HTML consolidato (HTTPS 200): `https://arianna.cr.piemonte.it/iterlegcoordweb/dettaglioLegge.do?urnLegge=urn:nir:regione.piemonte:legge:2026;1`
  - REST plain-text (HTTP 200): `http://serviziweb.csi.it/normacatsrvrest/rest/normacat/testo?anno=2026&numero=1&tipo=legge`
- **Vincoli**:
  - `serviziweb.csi.it` presenta un hostname mismatch su HTTPS; il REST risponde correttamente in HTTP (con sporadici token `null` tra intestazione e articoli da normalizzare in parsing) oppure si può usare la pagina HTML HTTPS di `arianna.cr.piemonte.it` (che è consentita da `robots.txt`, il quale vieta solo `/allegati/`, `/dwd/`, `/htmlregolamenti/`, `/leggistatutarie/`).

---

### Verifica degli atti storici

- Per le leggi abrogate, ALUmbria collega le versioni per data. Il Lazio assegna ID diversi al testo coordinato e a quello storico, da abbinare per data e numero. LexView consente di richiamare il testo storico dell’articolo unico abrogato. Demetra può segnalare l’abrogazione nella nota redazionale anche quando indica «Documento vigente».
- Restano solo i metadati quando manca un articolato consultabile. Tra i casi verificati figurano la L.R. Basilicata 34/1987 e la L.R. Campania 16/2024 (testo solo in PDF), oltre a documenti finanziari di Demetra con corpo vuoto. Le schede prive di testo restano riprovabili.
- Bussola elenca le leggi pugliesi 32 e 33 del 2022 con data 01/01/2023. Il testo riporta invece 1 gennaio 2022. Il parser segnala e salta le date incompatibili con l’anno della ricerca per evitare di assegnare un URN incerto.

## 5. Rischi, limiti e gap non copribili automaticamente

1. **WAF e blocchi anti-bot (non aggirabili)**:
   - **Lombardia (`normelombardia`)**: F5 BIG-IP ASM respinge le richieste HTTP/HTTPS automatiche (`Request Rejected`) pur avendo un eccellente catalogo CC0 1.0 su `dati.lombardia.it` con link diretti XML. Soluzione consigliata: contatto istituzionale con il Consiglio regionale o richiesta di dump bulk/whitelisting (non bypass WAF).
   - **Veneto (`consiglioveneto.it`)**: HTTP 403 al probe standard.
2. **Certificati TLS incompleti o errati**:
   - **Marche** (`consiglio.marche.it`, `norme.marche.it`), **Valle d'Aosta** (`consiglio.vda.it`), **Abruzzo** (`regione.abruzzo.it`), **Campania** (`consiglio.regione.campania.it`), **Liguria BURL** (`burl.it`). Richiedono segnalazione o configurazione verificata della catena intermedia CA (mai disabilitare ciecamente la verifica TLS in produzione).
3. **Indisponibilità del servizio al momento del censimento**:
   - **P.A. di Bolzano (`LexBrowser`)** risultava offline (`Servizio non disponibile`) su entrambi i domini (`provincia.bz.it` e `provinz.bz.it`). Andrà riprovato prima della Wave 3.
4. **Bilinguismo e parità giuridica dei testi**:
   - **P.A. di Bolzano** (IT/DE, parziale Ladino), **Regione Trentino-Alto Adige** (IT/DE) e **Valle d'Aosta** (IT/FR) richiedono lo schema dati multilingua (testi paralleli con stessa chiave atto + campo `lang`), altrimenti si perde metà del corpus giuridicamente vigente.
5. **Licenze non dichiarate sui portali web**:
   - Solo **Trento, Calabria, Piemonte, Marche, Puglia (CSV)** dichiarano esplicitamente **CC BY 4.0** e **Lombardia** dichiara **CC0 1.0** sui rispettivi cataloghi `dati.gov.it`. Per le restanti regioni i testi di legge sono esclusi dal diritto d'autore ai sensi dell'art. 5 L. 633/1941 (*atti ufficiali dello Stato e delle Amministrazioni pubbliche*), ma le note redazionali e i testi coordinati editoriali dei Consigli regionali richiedono attribuzione della fonte e rispetto dei termini d'uso del portale.
6. **Qualità disomogenea tra testo originario e testo vigente**:
   - In Molise, Sicilia, Abruzzo, Basilicata e Regione TAA una parte consistente degli atti storici esiste solo come scansione PDF nei BUR/GURS e resta fuori perimetro strutturato (richiederebbe eventuale pipeline separata o fallback).
