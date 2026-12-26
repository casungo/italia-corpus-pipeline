"""Reproducible reviews of specific Normattiva exports."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import zlib
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date

from .snapshot import QualityGateError


@dataclass(frozen=True)
class CatalogException:
    """Audited shortfall of one collection format, keyed by (collection, kind).

    ``shortfall`` is the exact expected-minus-found gap of the audited edition
    and ``min_found`` the audited number of indexed acts: the gate accepts a
    refreshed edition only while the live shortfall stays identical and the
    found count never drops below the audited floor.
    """

    shortfall: int
    min_found: int
    expires: date
    reason: str


@dataclass(frozen=True)
class InventoryException:
    """Audited discrepancy between the collection formats, keyed by collection.

    ``formats`` is the audited sorted format string (for example ``"MOV"``);
    ``differences`` pins the exact missing/extra identity sets per format by
    count and SHA-256 of the sorted (URN, codice redazionale, publication)
    tuples. A refreshed edition passes only when every difference set is
    byte-identical to the audited one; added, removed or substituted acts fail
    closed.
    """

    formats: str
    differences: dict[str, dict[str, tuple[int, str]]]
    expires: date
    reason: str


type OverlapSource = tuple[str, str, str]  # archive, XML SHA-256, rendered body SHA-256
type OverlapKey = tuple[tuple[str, str, str], str, OverlapSource, OverlapSource]


@dataclass(frozen=True)
class OverlapException:
    expires: date
    reason: str
    reference: str | None = None
    evidence_sha256: str | None = None


@dataclass(frozen=True, slots=True)
class BaselineException:
    """Audited 2026-11-11 pre-history-sync baseline disconnected from Normattiva's archive.

    Keyed by ``(urn, codice_redazionale, sha256(before_body))``. Accepts only
    that exact audited baseline text before ``expires`` and replays only
    verified events strictly after ``after_day``. The new snapshot is still
    checked fail-closed against the newest verified event.
    """

    after_day: str
    expires: date
    reason: str


def overlap_digest(key: OverlapKey) -> str:
    """Pin identity, date and both archive/member renditions, selected source first."""
    return hashlib.sha256(json.dumps(key, separators=(",", ":")).encode()).hexdigest()


# Audited on 13 December 2026. Each indexed XML member was matched by name
# against the ZIP. Empty directories are evidence of an omission, never acts.
_ARCHIVE_REVIEW_EXPIRY = date(2027, 3, 13)

_EMPTY_CONVERSION = "LEGGE_19400418_562 è presente solo come cartella vuota."
_EMPTY_DPCM = "Il DPCM 14 ottobre 2026, n. 223 è presente solo come cartella vuota."
_EMPTY_DPR = "Il DPR 30 giugno 2000, n. 230 è presente in V solo come cartella vuota."
_REGI_OMISSIONS = (
    "9 cartelle vuote. Nelle cartelle con più pubblicazioni M, "
    "il pacchetto contiene un solo XML per cartella."
)
# Audited on 13 December 2026 against the collection catalog. Each entry pins
# the exact shortfall between the catalog count and the indexed identities,
# the audited found floor and an expiry. A refreshed edition that grows the
# catalog and the indexed acts together keeps the review valid; a growing
# shortfall (a new catalog entry without an indexable XML), a found count
# below the floor, or the expiry fails closed. Every ZIP XML member must still
# be indexed: the plan rechecks the full ZIP membership against SQLite before
# this review applies.
CATALOG_EXCEPTIONS = {
    ("Atti normativi abrogati (in originale)", "O"): CatalogException(
        177, 123869, _ARCHIVE_REVIEW_EXPIRY,
        "Mancano 177 XML già nello ZIP. 11 cartelle non contengono un XML. "
        "Restano 166 unità di catalogo senza un membro identificabile.",
    ),
    ("DL e leggi di conversione", "M"): CatalogException(
        1, 7449, _ARCHIVE_REVIEW_EXPIRY, _EMPTY_CONVERSION,
    ),
    ("DL e leggi di conversione", "O"): CatalogException(
        1, 7449, _ARCHIVE_REVIEW_EXPIRY, _EMPTY_CONVERSION,
    ),
    ("DPCM", "M"): CatalogException(
        1, 363, _ARCHIVE_REVIEW_EXPIRY, _EMPTY_DPCM,
    ),
    ("DPCM", "O"): CatalogException(
        1, 363, _ARCHIVE_REVIEW_EXPIRY, _EMPTY_DPCM,
    ),
    ("DPCM", "V"): CatalogException(
        1, 363, _ARCHIVE_REVIEW_EXPIRY, _EMPTY_DPCM,
    ),
    ("DPR", "V"): CatalogException(
        1, 47764, _ARCHIVE_REVIEW_EXPIRY, _EMPTY_DPR,
    ),
    ("Regi decreti", "M"): CatalogException(
        9, 91337, _ARCHIVE_REVIEW_EXPIRY, "9 cartelle prive di XML.",
    ),
    ("Regi decreti", "O"): CatalogException(
        363, 90983, _ARCHIVE_REVIEW_EXPIRY, _REGI_OMISSIONS,
    ),
    ("Regi decreti", "V"): CatalogException(
        363, 90983, _ARCHIVE_REVIEW_EXPIRY, _REGI_OMISSIONS,
    ),
    ("Regolamenti governativi", "V"): CatalogException(
        1, 1943, _ARCHIVE_REVIEW_EXPIRY, _EMPTY_DPR,
    ),
}

# Audited on 13 December 2026 against the ZIP inventories. Each entry is keyed
# by the exact collection name and pins its audited formats. The set digests
# cover the sorted (URN, codice redazionale, data di pubblicazione) tuples: a
# refreshed edition may add or update acts symmetrically on every format (the
# whole-ZIP digests then change) while the audited symmetric differences stay
# identical, but any count change, substituted identity or dropped difference
# set fails closed until the refreshed archives are reviewed again.
_DPR_MISSING = {
    "V": {"missing": (1, "90dfbb53f6249665a849b7f58e9fd63f4238e882d40a2b06c8d8d53d0367bd11")},
}
_DPR_REASON = _EMPTY_DPR + " O e M contengono l'originale e M contiene sei versioni datate."
_LUOGOTENENZIALE = (1, "7e593ebca6feb3cb16d9ff23f15f610411a7a467d548fbacd103e0d724d07d6d")
INVENTORY_EXCEPTIONS = {
    "DL e leggi di conversione": InventoryException(
        "MOV",
        {"V": {"extra": (2311, "f6d24d1c961fda3ae0cdc23939837e3cb50b231139569407d503b052fc97e8d2")}},
        _ARCHIVE_REVIEW_EXPIRY,
        "V include 2.311 identità presenti in O, M e V di Leggi di ratifica. "
        "2.304 XML sono identici e 5 testi differiscono rispetto a V di Leggi di ratifica. "
        "La cronologia proviene dai pacchetti datati di Leggi di ratifica.",
    ),
    "Regi decreti": InventoryException(
        "MOV",
        {
            "O": {"missing": (354, "430e49c8f0e49c4b8647de666ecd92d0fe897b2fa9e34f69690dc0079a0787ea")},
            "V": {"missing": (354, "749aa61ab719fd1f0faab141d35cc294f638329d818d6eef2ee97b68c8351c44")},
        },
        _ARCHIVE_REVIEW_EXPIRY,
        "O e V contengono un XML per cartella. M conserva più pubblicazioni nelle stesse "
        "cartelle. O e V omettono 169 identità in comune e 185 distinte ciascuno. "
        "M ha un solo originale per ciascuna delle 539 identità e versioni datate distinte.",
    ),
    "DPR": InventoryException(
        "MOV", _DPR_MISSING, _ARCHIVE_REVIEW_EXPIRY, _DPR_REASON,
    ),
    "Regolamenti governativi": InventoryException(
        "MOV", _DPR_MISSING, _ARCHIVE_REVIEW_EXPIRY, _DPR_REASON,
    ),
    "Decreti legislativi luogotenenziali": InventoryException(
        "MOV",
        {"O": {"extra": _LUOGOTENENZIALE}, "V": {"extra": _LUOGOTENENZIALE}},
        _ARCHIVE_REVIEW_EXPIRY,
        "M omette 043U0381. O e V contengono lo stesso XML originale. Regi decreti e "
        "Atti normativi abrogati usano lo stesso codice per un atto con URN di regio decreto.",
    ),
    "Atti di recepimento direttive UE": InventoryException(
        "MOV",
        {
            "O": {"missing": (1, "d45985dba140addffbb6212d0bc0aff9ce74ca69286a49f6b5c80ea48369c22d")},
            "V": {"missing": (1, "d45985dba140addffbb6212d0bc0aff9ce74ca69286a49f6b5c80ea48369c22d")},
        },
        _ARCHIVE_REVIEW_EXPIRY,
        "M include il D.Lgs. 229/2026 (26G00247, direttiva UE 2024/2881 sulla qualità "
        "dell'aria), pubblicato il 14 dicembre 2026 e in vigore dal 29 dicembre: le "
        "edizioni O e V del 17 dicembre 2026 non lo contengono ancora. La cronologia "
        "dell'atto proviene dall'archivio M.",
    ),
}


@dataclass(frozen=True)
class RenditionReview:
    """Audited wording change of one verified dated text.

    The two digests pin the normalized plain wording on both sides of the
    transition, independent of link destinations and anchor attributes. A
    re-export whose wording digest differs from the audited one still fails
    closed; so does any drift of the committed text the review started from.

    ``mode`` decides the outcome once both digests match: ``adopt`` publishes
    the re-export's wording (upstream corrected the dated text); ``pin``
    restores the committed verified wording into the cached row because the
    re-export regressed against the direct export of the same day.
    """

    previous_wording_sha256: str
    wording_sha256: str
    expires: date
    reason: str
    mode: str = "adopt"


def wording_sha256(markdown: str) -> str:
    """Digest of the normalized legal wording, stable across link drift."""
    from .law_history import _body, _plain

    return hashlib.sha256(_plain(_body(markdown)).encode()).hexdigest()


REVIEWED_RENDITIONS: dict[str, RenditionReview] = {
    # Normattiva regenerated thirteen archive editions on 22 December 2026 with
    # a changed export engine. Each entry pins the normalized wording on both
    # sides of one verified event, arbitrated against the direct export of the
    # same day: adopt when the direct export confirms the re-export, pin the
    # verified text when the re-export regressed.
    "17G00103/2024-07-14/versione": RenditionReview(
        "06b2e43d01b72cf51e27b6f8dfafabb629598da8965a20e59a362255b123f2b1",
        "9df148dea7bf3898dcad056a8641731d92235404356bc444694aa546ebb7703c",
        _ARCHIVE_REVIEW_EXPIRY,
        "Re-export del 22 dicembre 2026: rimossa la nota di aggiornamento spuria ripetuta "
        "e ripristinato il testo degli articoli inseriti; l'export diretto as-of 2024-07-14 "
        "coincide con la nuova resa.",
        mode="adopt",
    ),
    "002G0139/2026-10-31/versione": RenditionReview(
        "637e025f01b0ea8e0ac448ebb5e1c3940660eb4158318a079c49ddbe57707478",
        "45a82340af05afc939bccc86a7d8b4e7921096400f2bfbd216bb964341e01f83",
        _ARCHIVE_REVIEW_EXPIRY,
        "Re-export del 22 dicembre 2026 regredito: mostra il comma non abrogato mentre "
        "l'export diretto as-of 2026-10-31 mostra l'avviso di abrogazione (D.Lgs. 186/2026) "
        "coincidente con il testo verificato.",
        mode="pin",
    ),
    "090G0363/2026-10-31/versione": RenditionReview(
        "c31686ddc0bc2411e975c02985be9ab5ab6557bc74104336007dba49c5e58d4d",
        "731d24314ef3589596757ae837a5240fccca152fc6253fcd9b03953ef375cb69",
        _ARCHIVE_REVIEW_EXPIRY,
        "Re-export del 22 dicembre 2026 con annotazioni aggiuntive; l'export diretto "
        "as-of 2026-10-31 coincide con il testo verificato.",
        mode="pin",
    ),
    "22G00133/2026-11-06/versione": RenditionReview(
        "0614cd5e01c44b3c855463b258908804ef8c49cb843257cf6fec11e1bfcb7c81",
        "8d343f4ab740f0db2178685098b4a305610a0bda8e74c7e90ec3c52ff1e9ff1e",
        _ARCHIVE_REVIEW_EXPIRY,
        "Re-export del 22 dicembre 2026 con 4.545 caratteri in meno; l'export diretto "
        "as-of 2026-11-06 coincide con il testo verificato.",
        mode="pin",
    ),
    "074U0689/1975-03-29/versione": RenditionReview(
        "75ebc74bd6b010eb283bab21512ce6502f5a48e471a0dcb2c109887fafdd5e32",
        "6470dd1e12816bba4383f186165d35b99fd587aa73e9d81d0355a0a0e7eb727c",
        _ARCHIVE_REVIEW_EXPIRY,
        "L'export diretto as-of 1975-03-29 aggiunge «1973.» dopo «31 dicembre» rispetto "
        "al testo verificato; il re-export diverge ulteriormente. Si conserva il testo "
        "verificato fino a una resa diretta stabile.",
        mode="pin",
    ),
    "005G0244/2026-04-25/versione": RenditionReview(
        "2c126a42233f85eddf854b72d910ae1612f914e68d33652e53db735301ff420f",
        "3cf3a48f95a1159a7c415b33f6222457653047afe694f1208a5013d6f637f4e8",
        _ARCHIVE_REVIEW_EXPIRY,
        "Re-export del 23 dicembre 2026 privo del preambolo di emanazione (1.022 caratteri); "
        "il testo normativo dal Titolo I coincide integralmente e la vigente V conserva il "
        "preambolo. Si conserva il testo verificato.",
        mode="pin",
    ),
    # Audited 24 December 2026 entry-day versions initially committed from M
    # before Normattiva refreshed V to match the direct export.
    "005G0104/2026-12-24/versione": RenditionReview(
        "5a89a568b6b8c97a52377f9af6110e89995a23c8d04be1298514be72650f8345",
        "7612893892d9c74f03991ae147b0d2c7b71d533d661e2171ab340d6fca3dc14d",
        _ARCHIVE_REVIEW_EXPIRY,
        "Aggiornamento di V del 24 dicembre 2026 (coincidente con l'export diretto): "
        "corretta la punteggiatura finale (';' invece di '.') prima della lettera f-ter.1 "
        "rispetto al testo di M.",
        mode="adopt",
    ),
    "004G0131/2026-12-24/versione": RenditionReview(
        "5ec22516a25969861d09746e95ca96840c2e54a885a42b967361a438e6a55ebf",
        "14b15d0e783b41d10877a68c00737188f2229f201f251962f2fa8850e4636ab2",
        _ARCHIVE_REVIEW_EXPIRY,
        "Aggiornamento di V del 24 dicembre 2026 (coincidente con l'export diretto): "
        "il comma 6-sexies dell'art. 14 e' strutturato come <paragraph> distinto invece "
        "che in coda al comma 6-quinquies come in M.",
        mode="adopt",
    ),
    "17G00222/2026-12-24/versione": RenditionReview(
        "1405d613f9759c28c6049cbc7b4c15fc489407b760ea2882880000986ffc5879",
        "a9066ff683d9a17c2efecdfd084d178237fdcd16dbc6a63858795ba4fae3ed22",
        _ARCHIVE_REVIEW_EXPIRY,
        "Aggiornamento di V del 24 dicembre 2026 (coincidente con l'export diretto): "
        "richiamo di nota editoriale '(113)' invece di '((113))' rispetto al testo di M.",
        mode="adopt",
    ),
}

# M, V, and the direct export on both requested dates. The XML of 20G00067
# folds the rubrics of articles 6 and 18 onto different lines in M and V.
# Direct exports put the rubrics of articles 6, 12, 18 and 20 in <heading>
# instead of the leading unnumbered <paragraph>. The rest of the text agrees.
CURRENT_EXCEPTIONS = {
    (
        "27953ab1b0c37f23ea816d3d444a06d65dd306467eb88f64cd80750fdc19a171",
        "a7b8bafe02a3650a728eee91bd5fd10f494166067bd49a1bbd28114d3e519b75",
        "f7d01cf03db977db05113e73c08e1aef3c56832392f584f540bf966ffdc4cd69",
    ): {
        "expires": "2027-03-13",
        "reason": "20G00067: diversa impaginazione delle rubriche degli articoli 6, 12, 18 e 20",
    },
    (
        "49c7921d14c3c19d59bdbb66e941288113af1d9f387efa83369852ccb83b2932",
        "709c22b3e7c2409f545e15937f612a56eafb9eed139eca160ba767ad6cb21a95",
        "9ea1523a1542b340cfcddd64b4de4bdfb758e90555e1699684064a302f6949f8",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "15G00146: la resa testuale coincide con M alle due date interrogate.",
    },
    (
        "c47ebc129e65a46bf360f300d29afe673bea165a6cebad9b3bfd16de16c163e9",
        "5b7acf4523fcd57184eaaae09e40cb02dfeb595681410f22026284ef7125f0af",
        "2f0adadb218a273406db5d44d8f94aab264cb39d70704389568804d163363fc0",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "24G00026: la resa testuale coincide con M alle due date interrogate.",
    },
    (
        "c118bc4b52ab363057334594e0b9d3f2765fbc7cf371a221f7bdef8547c911c1",
        "d3b912ce39dcd4411a9d0f4a1f93713014db6abd6acf39a1244d809fb9f5dc04",
        "8ef09737d9ecf8ee37874f683770d9a90ce7fbbc39d612d84662166bdeda21b9",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "24G00192: la resa testuale coincide con M alle due date interrogate.",
    },
    (
        "1e4417ed7164cf9204dd43ce4c6ae7e88260a19b03a6c359ceaae865d7c9cacd",
        "600db2a5cdffc0b5c93884ef0329447b11343e4fd4d754f9b6a6b79b97df5b75",
        "cd6dc85ad89b393940708317b2b6947fe6fa3a583a327a45ed7e82cf8a0490ee",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "000G0384: M e V coincidono con la resa testuale delle due esportazioni dirette.",
    },
    # Audited against the 13 December 2026 direct exports of the six new
    # collections. In every entry the export serves the same version as the
    # archived M/V renditions; the resa differs only per impaginazione:
    # sillabazione spezzata, rinumerazione delle note, celle di tabella
    # riallineate e rinvii interni rese come collegamenti invece che come
    # testo tra parentesi quadre di modifica. Nessuna differenza di testo.
    (
        "23448b967a70f6bca2d0be1a62781fdb74371b65bde03d7125145d03f817bb22",
        "5afcd08d98ca3f08ede10518ba508ab2434d1a9a81ac8735095dc638800fcce5",
        "077a8edbfcd5b746ee41593a98f50d6e786f56fcb3cccee83fe993177175f8af",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "057U0361: l'esportazione diretta applica gli emendamenti della l. 180/2026 "
                  "assenti dalla resa archiviata (382 righe di resa differenti); versione invariata.",
    },
    (
        "1120d53f5e87d16d40ea2a5ca5192ce38b4ceb2dde4a1fed14044ef7e0020e8d",
        "15dba664be66563e4006b5199d37f86aa988a23ae166fd53058d54ec109407a2",
        "c212c6bbaef6ae5dddbc8b3dcf5bf9ce211f6ea6b13241b146be100a568de8ce",
    ): {
        "expires": "2027-03-13", "selected": "V",
        "reason": "072U0641: la tarffa allegata e' resa con larghezze di colonna diverse; "
                  "la resa V coincide con l'esportazione diretta alle due date.",
    },
    (
        "44518151e10ed5a5d9a702f9e06ea295087526738ecc410917e135bac5e73a58",
        "e0d1e1b274c392a8d615825785500107f74e2b36b5eeed3102690b65328bb438",
        "9471619d16984b66b4f9c374b5d14551d578599b92f2849a40c8b4bb6f99e479",
    ): {
        "expires": "2027-03-13", "selected": "V",
        "reason": "074U0689: l'anno '1973' della cella e' ripartito su riga separata nella resa "
                  "archiviata e unito nel resto; la resa V coincide con la diretta.",
    },
    (
        "e8208712e069336cf05fd34c7056c44bd43375640200067d6523cbbd6aa21a2b",
        "78ebb5ee61a0d864810732e741f5bc8415ec6cda08fccdc06a93b18c838af4e6",
        "27d789111910a242a0f4482fb91d8ff29c2405cb8bc6af9d10442e94b966b271",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "091G0272: sillabazione 'indi-cate' nella resa archiviata contro 'indicate' "
                  "nella diretta; il resto del testo coincide.",
    },
    (
        "c888f08a1e41eb9066c174b3e3a0a965e4b06855b1de0c40d3c5a5057c3f08fd",
        "1f4d1352c63755b5fd57f2c924839ae8ab757ec2d5b9717ad2cd2b128ba5faac",
        "0bdb6b37ff013b596ada5f3f483330df25d4e73aad674ac10c26ed4cb6563f0e",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "096G0254: le modifiche sono rese come testo tra parentesi nella diretta e come "
                  "rinvii nella resa archiviata; il testo delle norme coincide.",
    },
    (
        "57b405e1feffe8607275ec30c45a89226ba2c47ed494c34f33f934223e04028e",
        "5398ed66c0fa83d2611efacbc95efd99a294945b967bd1282ad1f14e6599b18b",
        "6dc0d3bdbbe589a464892519cec703a363ca0348cd6ed69b4388fb6c8ce38c43",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "097G0257: l'adesione ai verbali e' ripartita su righe diverse dalle due rese; "
                  "il testo coincide.",
    },
    (
        "9585bfcfc2f1f8745d73fb9a0972421a556ad4418e7181d23854ca9849adbd29",
        "e0c46702307eb19fb0931a34991f43ebcd4890607ceb1dcc7b839487e5179f42",
        "eada53e488d3d519f89084fc4549c781ef1547109f717bc328e7522942e72ac5",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "097G0273: i blocchi di modifica sono resi per riga nella diretta e per comma "
                  "nella resa archiviata; il testo coincide.",
    },
    (
        "9585bfcfc2f1f8745d73fb9a0972421a556ad4418e7181d23854ca9849adbd29",
        "e0c46702307eb19fb0931a34991f43ebcd4890607ceb1dcc7b839487e5179f42",
        "db7663b6a178bea91bcc8e1ae42d93ceb6a0ad12c0d10e9e1ff5d858fc13d39b",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "097G0273: dal 17 dicembre 2026 l'esportazione diretta reinserisce "
                  "'del 75 per cento' all'art. 8 c. 1 e riscrive gli aggiornamenti 4-6 "
                  "(con refuso 'che he'), restando identica alle due date interrogate; "
                  "la resa M resta integra e conserva l'art. 4 c. 3 lett. a)-d) assenti in V.",
    },
    (
        "f2401c73f72498833ca4275652c1a7610b697272e53f40df3730164ca35e3995",
        "17ee99b11b3c9d4e3dcb2c9352e4f3d1af0a36d9a225311b9fc6f789d3c41b32",
        "b6810707570466720d15d6da3ae03fc83bd78fef85ba9a2b911f3a6e34e73eeb",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "097G0499: numeri di comma ('2-bis.', '3-bis.') presenti solo nella resa "
                  "archiviata; il testo coincide.",
    },
    (
        "c3c08e1e620939d861c4727f16e2ba39465e05674c2fc7075be3b880bd8b47d4",
        "ed15850626b4b513b0ae2265c60a3f8e56b0e80c6fa2e3aa0a10eeca337f86a7",
        "ccd1e25afb6417f2324ca4ef9d1203a29b781774ddb342a3a4888c962b8ee593",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "099G0098: numeri di comma ('1.') presenti solo nella resa archiviata; "
                  "il testo coincide.",
    },
    (
        "08a0bd928ca91e1b0b50c1c867fbd7bbc528f38e762bacb55d6707d9f3ee0fcc",
        "8ad3d56d63c843a3cf96b5a8abe454c943c22b5f04e36c5c8b5c885a2209c450",
        "8316d6b57c1a580bdca7b7e16285ab539e99aaa6da3c1448f1fe595a39c4b9c3",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "000G0112: numeri di comma ('2-bis.') presenti solo nella resa archiviata; "
                  "il testo coincide.",
    },
    (
        "88c9b11fd851c8be35a85d8995a8111f69509df8149907f9f2d2d254753801b2",
        "1a11b622a37a00ecaeee835ccd8e427a64dc2afb17b2faea151e033bcc25d636",
        "9ee857759353c73464612cc2867a74ac428e1b4617e7214c7c0a26a0b0be8959",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "14G00190: riga vuota dopo la virgoletta nella resa archiviata, assente nella "
                  "diretta; il testo coincide.",
    },
    (
        "656fa2813e793d6105b426e9df1e7e52226a294a4e4494a4eb0b9c907d986c2a",
        "4cce31e1a6da888f1d77a214f74c4f40dbb40cab8616fd83644c17ebf3210eab",
        "d962844fcaeb7f2a0399f3957781e552fffb70b37db764ed7d02efa831702aec",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "24G00191: il rinvio all'art. 37 del d.l. 223/2006 e' reso come collegamento "
                  "nella diretta e come testo tra parentesi nella resa archiviata.",
    },
    (
        "b4b86ec8cab0864e5c00a15c2b6950c5b5a8fbf465b4cf9185edc49918e40bae",
        "99442fbac8410e0023ab711d1fe82968fa55ef78a89db123bf5ae976b0560e64",
        "2beba14d002b7229e24efc230e29ab5a2c3d4a60e02bc1dd009967e4d2fcb4f5",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "011G0066: le note editoriali sono rinumerate ((89) contro (48)) tra le due "
                  "rese; il testo coincide.",
    },
    (
        "674925cf31863c7ecbade1ff6bf66d114c463f939e686d96cb669937a80bb907",
        "aa7b0efb94d4d0f96a2436b7197da26215d81d220d4cc5bb8f6b3c024e8e7e51",
        "5c4c0a012eebee6a52cbd8fe922e346346c7db234c01a9e081e44fec36226574",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "23G00222: la rubrica dell'articolo e' unita all'intestazione nella diretta e "
                  "resa su riga separata nella resa archiviata; il testo coincide.",
    },
    (
        "1d4b90406586a05390ddccfa7b427beb08bd999c14e312ea6eb7fef0eb53477e",
        "da96314ac831b80ef70c73c3eeb41ae88085a3bb15f2ec5bc0c7118f296b3f84",
        "605415d444e398c8e03de0f3960c95e8c0d662c4393624b67c0f244c1852e520",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "25G00124: il fac-simile dell'allegato tecnico e' reso con larghezze diverse; "
                  "il testo coincide.",
    },
    (
        "96252ecb4931654436cbd88fb7036002fb83716066777325165b32d804f266cc",
        "a6441359212de3cfa0a75ffa9144aa9c49c6595336b9f050d2db6316ee43a985",
        "86d630cd349dee9a9fe1bf51a92fa8685154adb337f48726b006b93b3992aa5e",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "097G0490: elenchi numerati resi con capoversi uniti nella diretta; "
                  "il testo coincide.",
    },
    (
        "ba6ce93f73776dd31e2bf628ef995163d8c7bf7992f05cf885f2086d69bc87f6",
        "5bd7532d0faf1c3668c826ad9dc2ed7bed9edb0d2d832958cb012418bee34e1a",
        "e28e1400bd6404deee276ca6c674066dead33f4dc8781c463bb5d4daade26ea1",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "042U0327: separatori di rubrica resi diversamente (revisione resa 10 maggio "
                  "2026); il testo coincide.",
    },
    (
        "5e7d8e4fc5577c49639212fec87fd62cab5becffdd60aeb0cd51fad9a2b8293c",
        "cc82e6dc63a04be56d44bc61523a10d5b8c6888247896604ee937cb02d973d36",
        "42e92e5d8f12181bffd538f629cd4d5a93efafd947da60dd860ee9ed0702be7d",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "065U1124: tabelle degli allegati rese con bordi e a-capo diversi; "
                  "il testo coincide.",
    },
    (
        "5bbc5f767dd68031c74708adcd994cf31011ae1f3ba6824fa225d38fe5857a6b",
        "e500a606135148fde8cb660b799bdf77dc5f691b8a1ea7306079d59b1dbe8bbd",
        "246e9161920be2155d4a967317d8891c08c61f5044297e929c3db05eded99e7a",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "24G00193: note e rinvii interni resi come collegamenti nella diretta; "
                  "il testo coincide.",
    },
    # Audited against the 24 December 2026 direct exports when the 2026-12-24
    # versions entered into force before Normattiva refreshed the V archives.
    (
        "5c377c15c5185001c92d0b6ab63422a2db403558ed36b5ffd7578305b29b8dbd",
        "12348b9f67d7006dddd72ebf885cfe2670fc9ef907853ba8a0d5f315ff705803",
        "ca36a2fc70eb5047580e5802e44ba49b28d584a124208ef8a8c95f04b5266de5",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "005G0104: M e diretta recano entrambe la vigenza 2026-12-24 (lett. f-ter.1) "
                  "assente in V; sola differenza di punteggiatura finale ('.' contro ';') "
                  "prima della lettera f-ter.1.",
    },
    (
        "505c809f1db9e127c32d3eab57695b8d9120253a00b0c27c33d700d5115a4075",
        "fe31399cf627f8714a2dd4af01e861c130bcebdb0c84f690d9359a8aef5e376b",
        "2a3472e6afbc9196f021f6f82bbd5795a08f5e9a6680528264a5ae4f8eb3d8fa",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "004G0131: M e diretta recano entrambe la vigenza 2026-12-24 (art. 14 "
                  "commi 6-bis..6-sexies) assente in V; M mantiene '6-sexies.' in coda al "
                  "comma 6-quinquies mentre la diretta lo separa in un <paragraph> distinto.",
    },
    (
        "6e103c5805d4e7096c6f4ca009380c76bc2a1093b0af4ef1f24d8fbd24d4c34b",
        "fd48888acca0209a15cc0c18fed849b91685e6f35d1cebfcdd318b6886b11ff9",
        "1d3dca7a9beb667f62bcbff9a92daeee9c5c2e65f9c6d1fcffe4a432b9dc0876",
    ): {
        "expires": "2027-03-13", "selected": "M",
        "reason": "17G00222: M e diretta recano entrambe la vigenza 2026-12-24 assente in V; "
                  "sola differenza del richiamo di nota editoriale '((113))' contro '(113)'.",
    },
}


# Reviewed against the 12 December 2026 release. Never apply the corrections
# blindly to a refreshed archive or to another regulation with a similar title.
PENAL_MEMBER_SHA256 = "148ea8588fa905fc256ca81c44bf1938e684b576c1b0478608a1ed1241b132c8"

# Direct exports whose only role is an editorial annotation of the reviewed text.
_PENAL_EDITORIAL_NOTES = frozenset({"2026-11-18", "2026-12-10"})

# Reviewed exceptions to the O/M original-text reconciliation gate, keyed by
# the (source_sha256, source_sha256) pair of the two renditions: the fac-simile
# archive O first, the initial multivigente version M second. Each entry is a
# real textual difference between the two renditions of the same initial text,
# verified by hand against the pair and not explainable as a mere rendition
# difference; the reason states what was checked. After the expiry date the
# exception lapses and the gate fails closed again until the pair is reviewed
# against the refreshed archives.
REVIEWED_EXCEPTIONS: dict[tuple[str, str], dict[str, str]] = {
    ("9616eccdb996d01d635d9bafb5396d938398fc0cd2a68e56e52bf55ae53bf2d0",
     "98525eb6fcde220dcb04a42cb4688a76068ddb94974e018562cf14438404dbab"): {
        "code": "000G0304",
        "reason": "Variante di battitura nella stessa riga: 'testo unico mi ordine' (O) contro 'testo unico in ordine' (M)",
        "expires": "2027-03-13",
    },
    ("c6975025d680e58153a5b6a60033f40842b47a82f40cd707c2144bc782d369f3",
     "d1891f2205028886067633ab913d8939b1c49646ad1a4ce5240daadcc67856e6"): {
        "code": "085U0298",
        "reason": "Cifra della data: '1° settembre 1967' nel fac-simile, '10 settembre 1967' nella resa M",
        "expires": "2027-03-13",
    },
    ("a8e28122a5a9cf8619eae154c4cb6f8797421b157f009efe0cb602409e5b8de3",
     "aaf0c49df7a8bee0198bda4b1155bc0e4e6868153758e08147e073fe021cb4bb"): {
        "code": "091G0096",
        "reason": (
            "Il fac-simile duplica l'intestazione 'TITOLO I DISPOSIZIONI GENERALI' come "
            "riga di testo prima dell'ancora; colla di 26 caratteri oltre il tetto. "
            "L'originale in Atti normativi abrogati è identico all'XML M del DPCM."
        ),
        "expires": "2027-03-13",
    },
    ("4a36f56c0723ee04ec2fc66fa7b868a10222f5adcf468ee3387bc00dfbe09d34",
     "a08c7c66a951b40c87b68b3b1ce7ff4ab0705f9831bc6006bb0b578d827c0496"): {
        "code": "099G0118",
        "reason": "La resa M numera i commi ('1.', '2.', ...); il fac-simile li lascia senza numero",
        "expires": "2027-03-13",
    },
    ("68984a7932eed6e5023540da9d4a2d48bfb9e59f2ace9f920d3968967d8a0d62",
     "35058af43aa73e820418599865ac0d6cb57c696e410b5138ccd427bf77633746"): {
        "code": "20G00198",
        "reason": "Tabella degli impianti resa con escape <BR> e barre differenti nel fac-simile (5 righe di tabella)",
        "expires": "2027-03-13",
    },
    ("e792175f36266ec40b6067bfbeacd0e56a214f9d9c835909fade7c27dbba1b37",
     "12bfbb48afb80825b0e93b34fe58f7a89dcb5226cb1599b3b047123b9174193e"): {
        "code": "22G00111",
        "reason": "Note rese diversamente: la resa M spezza le note in piu' righe e aggiunge voci ('Si riporta il testo...')",
        "expires": "2027-03-13",
    },
    ("1b9f505ad90b45db9f24a5147515ed4be8ea931333c407872ee4e8120ae9c207",
     "17fb36805e2bf24d43e17ef04f7aba65cdaf3a3f4feef19ad07cd93ce1eae2f4"): {
        "code": "22G00201",
        "reason": "Il fac-simile contiene solo note e rinvii (con parte di provvedimento in formato grafico); la resa M riporta l'intero testo richiamato (1564 righe)",
        "expires": "2027-03-13",
    },
    ("043c26409f3a2926bc6abde98ea1133c4da72a5229b6ba79c983471b08867396",
     "98e4faa8558d75cff6519366718ddab6d7ecfe77c2d609d1a87bd3f0f439c898"): {
        "code": "23G00025",
        "reason": "Tabelle tecniche: frasi ripartite diversamente tra colonne e separatori ('____', '|') presenti solo in una delle due rese",
        "expires": "2027-03-13",
    },
    ("422483e4effcfb9026d5056f67830db2d3c4b07a0513ab5798e93cd856b43b07",
     "3f38a7319873230e1d85aebb99d275bd278fae95affcdb3d58d738a1d4f11b90"): {
        "code": "23G00095",
        "reason": "L'allegato delle modifiche in sede di conversione e' reso come testo in M (324 righe); il fac-simile ne riporta solo l'intestazione",
        "expires": "2027-03-13",
    },
    ("889ee3e9906d4801a6cafe2252c5a5a94831f0953ecd6b4b00344c20c367db97",
     "6387a1ce33277657447b0b9cd4257b4a404e89c1d9af2e7fe28b9ff70e9c16eb"): {
        "code": "23G00172",
        "reason": "L'allegato delle modifiche e' reso come testo in M (272 righe); avvertenze e formule con divisione di righe diversa",
        "expires": "2027-03-13",
    },
    ("9c2056b07c51890878c5e4770c813c5ad7ae6b7e2f771b01898083c5cfffeee8",
     "71ba538f824d87c46b0453dbb8bb7fe49d694bf825d0855a44c032b8bcf816a6"): {
        "code": "24G00067",
        "reason": "La resa M aggiunge un comma citato per esteso (art. 68 D.Lgs. 208/2021) assente dal fac-simile",
        "expires": "2027-03-13",
    },
    ("d622be4574358e5f2f6995f9bd3eac33dcc29b248fcb9d840fdc8dce498678f1",
     "37c501e366dbe6d089176f643fe5410470767554c8d27681f05df46a0957fcc4"): {
        "code": "24G00157",
        "reason": "Il fac-simile impagina il testo delle modifiche su righe brevi (6000+ righe); la resa M su righe piene (9 righe di differenza)",
        "expires": "2027-03-13",
    },
    ("7574cd763a984ead3ccbc5d2fcf969f65c88edb44460aea53f2107721e54669c",
     "8c61e4958bb34314e34b11bb846c0c037bf67a36999a0391ab0b0f938b187747"): {
        "code": "24G00231",
        "reason": "Il fac-simile contiene per esteso allegati e tabellati (1465 righe); la resa M-init solo la parte iniziale (10 righe)",
        "expires": "2027-03-13",
    },
    ("fa416c49b5e0b3dd1ef2685ce6f4bc8f154b694fbd81c80a4aec9f26409100b7",
     "1f5ca35651346d3a9f2c45d823f970a9d6821ff2548b445a18281795d48ed967"): {
        "code": "25G00085",
        "reason": "Numera del comma ('2.') presente solo nella resa M",
        "expires": "2027-03-13",
    },
    ("ec114caafdca68b5ad759c595f38ed7bfce1b8e1cce02346ffaf5eb73413b2fa",
     "2d151b614b866adb100fa6f9dcb98f6d1dbba2ecd7a37f5a2d94841790679c66"): {
        "code": "25G00149",
        "reason": "La resa M aggiunge ancoraggi HTML e intestazioni 'Art. N' per ogni articolo dell'allegato assenti dal fac-simile",
        "expires": "2027-03-13",
    },
    ("6b287c7ac05292785928f72509aa7fa4003dee43957924054a19bc6cf2a0929a",
     "f1777c572c694ac964edcc6adffff7bfec6bc005f103a616f7f29880ad847a81"): {
        "code": "25G00212",
        "reason": "Entita' HTML '&amp;' non decodificata nella resa M ('&AMP;' al posto di '&')",
        "expires": "2027-03-13",
    },
    ("94c273a8690009af01ef2ec3cbef2ae121b01baba4370845977451b91d84398d",
     "996991849d75d089a557f36860ba4453e21559de45f3ee063c31bbeb802fb64a"): {
        "code": "26G00131",
        "reason": "Gli allegati A/C/D (TUIR, D.P.R. 917/1986) sono in formato grafico nel fac-simile; la resa M li riporta come testo (5100+ righe con ancoraggi HTML)",
        "expires": "2027-03-13",
    },
    ("f41de7af2f202c27d6bbf0de4ba6d28e5d62d84801ff2e0702ccdf4dc14be96e",
     "5d8c669fb2e1394b4c943f279b75c18b385eb7c573d6a08fe61bb7a0e9d0fd34"): {
        "code": "26G00160",
        "reason": "Parte di provvedimento in formato grafico nel fac-simile; la resa M riporta formula di promulgazione e testo esteso in ordine diverso (4100+ righe)",
        "expires": "2027-03-13",
    },
}


def reviewed_exception(original: str, multi: str, today: date) -> dict[str, str] | None:
    """The reviewed exception for this pair of source digests, if not expired."""
    entry = REVIEWED_EXCEPTIONS.get((original, multi))
    if entry is not None and entry["expires"] >= today.isoformat():
        return entry
    return None


def navigation_headings(text: str) -> str:
    """Compare only the separator between a parenthesized rubric and its first paragraph."""
    return re.sub(
        r"(?m)^( *\(\( \([^\n]+?\)\.\)\))\.? *\n(?: *\n)? +(\(\()",
        r"\1\n\2",
        text,
    )


def before_note_404(body: str) -> str:
    # Gazzetta Ufficiale, 1a serie speciale 46, 18 November 2026, judgment 196.
    # Direct exports include the editorial annotation even for earlier queries.
    marker = "\n (404) (355)\n"
    text, count = re.subn(
        r"\n------------\n\nAGGIORNAMENTO \(404\)\n\nSuccessivamente la Corte Costituzionale "
        r"[^\n]+n\. 196 \(in G\.U\. 1ª s\.s\. 18/11/2026, n\. 46\)[^\n]+\n",
        "",
        body,
    )
    if count != 1 or body.count(marker) != 1:
        raise QualityGateError("Unexpected layout of judgment 196/2026")
    return text.replace(marker, "\n (355)\n")


def before_note_405(body: str) -> str:
    # Gazzetta Ufficiale, 1a serie speciale 49, 9 December 2026, judgment 209.
    # The 10 December 2026 consolidation appends this note and renames the
    # marker of the provision it annotates.
    marker = " (374) ((405))"
    text, count = re.subn(
        r"\n-{12,}\n\nAGGIORNAMENTO \(405\)\n\nLa Corte Costituzionale, "
        r"con sentenza 19 ottobre - 3 dicembre 2026, n\. 209 "
        r"\(in G\.U\. 1ª s\.s\. 9/12/2026, n\. 49\), ha dichiarato[^\n]+\n",
        "",
        body,
    )
    if count != 1 or body.count(marker) != 1:
        raise QualityGateError("Unexpected layout of judgment 209/2026")
    return text.replace(marker, " ((374))")


def _article_586(body: str) -> str:
    marker = '<a id="art-586" data-akn-name="article"></a>'
    if body.count(marker) != 1:
        raise QualityGateError("Missing or repeated article 586")
    return marker + body.split(marker)[1].split("<a id=", 1)[0]


def _digest(body: str) -> str:
    return hashlib.sha256(body.encode()).hexdigest()


def review_penal(
    db: sqlite3.Connection,
    active: list[tuple],
    direct: Callable[[str], tuple[str, str]],
    current_digest: str,
    until: str,
) -> dict:
    """Verify the text on both sides of each change before reconstructing it."""
    code = "030U1398"
    evidence = {}

    def read(day: str) -> str:
        text, digest = direct(day)
        evidence[f"{code}-{day}.xml"] = digest
        return text

    october = ("2026-10-23", "2026-10-31")
    idx = next((i for i, v in enumerate(active) if v[0] == "2026-09-30"), None)
    if idx is None or idx + 3 > len(active):
        raise QualityGateError("Unexpected sequence of Penal Code versions")
    days_tail = [v[0] for v in active[idx : idx + 4]]
    legacy_tail = (
        idx + 3 == len(active)
        and days_tail == ["2026-09-30", *october]
        and len({v[3] for v in active[idx:]}) == 1
    )
    refreshed_window = (
        len(days_tail) == 4
        and days_tail == ["2026-09-30", *october, "2026-12-10"]
        and active[idx][3] == active[idx + 1][3]
    )
    if not legacy_tail and not refreshed_window:
        raise QualityGateError("Unexpected sequence of Penal Code versions")

    september = before_note_404(read("2026-10-22"))
    first = before_note_404(read(october[0]))
    last = before_note_404(read(october[1]))
    annotated = read("2026-11-18")
    if (
        active[idx][3] != _digest(september)
        or first != before_note_404(read("2026-10-30"))
        or last != before_note_404(annotated)
        or last != before_note_404(read("2026-11-17"))
    ):
        raise QualityGateError("Conflicting dated exports for the Penal Code")

    consolidated_405: str | None = None
    if legacy_tail:
        current_export = read(until)
        if annotated != current_export:
            # A consolidation after the annotated note is acceptable only when the
            # 10 December 2026 export appends exactly editorial note 405 to the
            # article text verified on 18 November.
            if read("2026-12-10") != current_export or before_note_405(current_export) != annotated:
                raise QualityGateError("Conflicting dated exports for the Penal Code")
            consolidated_405 = current_export
        if _digest(last) != current_digest:
            raise QualityGateError("Conflicting dated exports for the Penal Code")
    else:
        consolidated_405 = read("2026-12-10")
        if (
            before_note_405(consolidated_405) != annotated
            or active[idx + 2][3] != _digest(annotated)
            or active[idx + 3][3] != _digest(consolidated_405)
        ):
            raise QualityGateError("Conflicting dated exports for the Penal Code")
        if idx + 4 == len(active):
            if read(until) != consolidated_405 or current_digest not in {
                _digest(last),
                _digest(consolidated_405),
            }:
                raise QualityGateError("Conflicting dated exports for the Penal Code")

    # The 1970 export differs from the baseline in precisely one word. Carry
    # that reading forward only while the whole article is byte-identical.
    from .history import compress_markdown_blob, has_markdown_blobs_table, read_version_markdown

    baseline = max(v for v in active if v[0] <= "1970-01-01")
    body = read_version_markdown(db, baseline[4]).decode().split("\n---\n", 1)[1][:-1]
    direct_base = read("1970-01-01")
    old, new = _article_586(body), _article_586(direct_base)
    if (
        old == new
        or old.replace("fatto prevenuto come", "fatto preveduto come") != new
        or body.replace(old, new) != direct_base
    ):
        raise QualityGateError("Unexpected changes to article 586 in the 1970 export")

    def reviewed(version: tuple, text: str, source_day: str | None = None) -> tuple:
        day, _, event, _, rowid, _ = version
        member, urn, sha = db.execute(
            "SELECT member,urn,source_sha256 FROM versions WHERE rowid=?", (rowid,)
        ).fetchone()
        header = read_version_markdown(db, rowid).decode().split("\n---\n", 1)[0]
        if source_day:
            member = f"{code}-{source_day}.xml"
            sha = evidence[member]
        if source_day in _PENAL_EDITORIAL_NOTES:
            day, event = source_day, "nota editoriale"
        md = (header + "\n---\n" + text + "\n").encode()
        digest = hashlib.sha256(md).hexdigest()
        articles = text.count('data-akn-name="article"')
        if not articles:
            raise QualityGateError("No articles in reviewed text")
        archive = "direct" if source_day else "Codici-M+586"
        existing = db.execute(
            "SELECT rowid,body_sha256,markdown_sha256 FROM versions WHERE archive=? AND member=?",
            (archive, member),
        ).fetchone()
        if existing is not None:
            # One canonical reviewed rendition per act member: the first
            # collection that verified this source member wrote the row. Later
            # collections replaying the same member adopt it unchanged, keeping
            # its row id stable so concurrent plans compare identical events.
            return (day, code, event, existing[1], existing[0], existing[2])
        if has_markdown_blobs_table(db):
            db.execute(
                "INSERT OR IGNORE INTO markdown_blobs VALUES (?,?)",
                (digest, compress_markdown_blob(md)),
            )
            inline_blob = None
        else:
            inline_blob = zlib.compress(md, 1)
        cursor = db.execute(
            "INSERT INTO versions(archive,member,code,urn,day,event,articles,"
            "source_sha256,body_sha256,markdown_sha256,markdown) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (
                archive,
                member,
                code,
                urn,
                day,
                event,
                articles,
                sha,
                _digest(text),
                digest,
                inline_blob,
            ),
        )
        return (day, code, event, _digest(text), cursor.lastrowid, digest)

    changes = 0
    for i, version in enumerate(active):
        if not baseline[0] <= version[0] < "2026-04-08":
            continue
        text = read_version_markdown(db, version[4]).decode().split("\n---\n", 1)[1][:-1]
        if _article_586(text) != old:
            raise QualityGateError(f"Unexpected article 586 on {version[0]}")
        active[i] = reviewed(version, text.replace(old, new))
        changes += 1
    if legacy_tail:
        active[idx + 1] = reviewed(active[idx + 1], first, october[0])
        active[idx + 2] = reviewed(active[idx + 2], last, october[1])
        active.append(reviewed(active[idx + 2], annotated, "2026-11-18"))
        if consolidated_405 is not None:
            active.append(reviewed(active[-1], consolidated_405, "2026-12-10"))
    else:
        assert consolidated_405 is not None
        active[idx + 1 : idx + 4] = [
            reviewed(active[idx + 1], first, october[0]),
            reviewed(active[idx + 2], last, october[1]),
            reviewed(active[idx + 2], annotated, "2026-11-18"),
            reviewed(active[idx + 3], consolidated_405, "2026-12-10"),
        ]
    resolution = {
        "selected": "direct",
        "direct": evidence,
        "article_586_versions": changes,
        "restored_versions": list(october),
        "note_404_publication": "2026-11-18",
    }
    if consolidated_405 is not None:
        resolution["note_405_publication"] = "2026-12-10"
    return resolution


# Audited against the exact dated Normattiva export on 13 December 2026.
# Each fingerprint covers the identity, day, both archive names and both
# pairs of XML/body digests. A different source or day requires a new review.
_DIRECT_XML = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY, "L’esportazione AKN alla data indicata coincide con l’XML scelto.",
)
_DIRECT_RENDITION = "La resa testuale dell’export AKN alla data indicata coincide con il testo scelto."
OVERLAP_EXCEPTIONS: dict[str, OverlapException] = {
    # 072U0637, 1972-11-11. Il riferimento all’art. 36 è nel testo originale a pagina 18.
    "fed1bb9eef92095db7b3cd16f4872e1270cb005b27bf453ccca2ec6336a853cc": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, "L’art. 33 rinvia all’art. 36 nella Gazzetta Ufficiale.",
        "https://www.gazzettaufficiale.it/eli/gu/1972/11/11/292/so/2/sg/pdf#page=18",
        "5f76d5cf0dcb3d0826cd583e5cc66aff8afe7db096437bd2757ad68a9258dd5a",
    ),
    # 001G0210, 2002-02-13 to 2008-05-07.
    "d31324df3ea5a292027113a52da7336b23afb54d07510399d9a085175117fc86": _DIRECT_XML,
    "28fd19d3a807a4f4b50bfb72d4081e7b59151af3324a36811797b0d398ff00da": _DIRECT_XML,
    "6a596d14390cde4112776ba3da6c23eab781cf28f81dd60cb309c34d448be1d3": _DIRECT_XML,
    "d0602796fecabf7ff1cb8df9e681248c88fb58e2f03ea5a95b28d94a67d41f07": _DIRECT_XML,
    "81d1a27c7fb73d7651a0f91ef130eea09535bda434b9e749c78b5f5144131fc5": _DIRECT_XML,
    "0301075bc5a797cbfd29a19ebb5fcc942be4bcfe1cd37c2b9b6dbd59e4a64949": _DIRECT_XML,
    # 001G0429, 2024-12-28.
    "839fef28e3dbfa97350dfa24bfc289803701e973503a3a0071d89bd7e1765b35": _DIRECT_XML,
    # 004G0041, 2021-07-31 to 2023-10-10.
    "8999c1048d5ceafa6cb66cef299c83f6bb01cd2f302fb6e1622e994f8bac076e": _DIRECT_XML,
    "d6ef4cae3dd9383889b9bddc379de942746469b09cd3471d65630f18fda3f6cb": _DIRECT_XML,
    "8c07e84d99601353ba21954adda78c9be75ebdee4542ce143d96778767683001": _DIRECT_XML,
    "0e4dde3d3ca18fb82c335929ace835ffee6ddcc8065c06f773cff047c366f181": _DIRECT_XML,
    "5aec79ffb4a9930b04e7cf4f2f15c0fa840d51deeed8b4a96602c5658d6903e7": _DIRECT_XML,
    "458f90d67ef0eb4efe089fe9152095d146b51430c863be7536941a42e4e0e168": _DIRECT_XML,
    "ce3ed5ca713faa1058df1b30e9d4a0ff6060b34b8b44af44349cda7252287a76": _DIRECT_XML,
    "981164f96d186448b09a3a4c793e03a5ec102b1a8e77f3203151851e45b1e4ae": _DIRECT_XML,
    # 005G0233, 2022-03-01 to 2025-03-12.
    "95b07feda80e66e9aa103b9cc928359e3eb2b722fe59641f8db46a0b1cc27997": _DIRECT_XML,
    "a47448f1f6545e5a8b9ceb18a532a38174337e2695011ca84809dd62a18c8054": _DIRECT_XML,
    "cd8a787e0eb4482f9747803b85881e95c6e099c23fdc0b7fda95ff9f0f98f21c": _DIRECT_XML,
    "4410d84e7e665441bfc995c6c4897bada0326ebced2043d666fe7f8a0ac6e3b5": _DIRECT_XML,
    "e1ef5f7ea0e8dbaf088ba5d3d80a9626c74129d9c0fc2d5bddb3eb194587aaaf": _DIRECT_XML,
    "f2e9f0f1da1ef92401995d69b3ff0ea08e122d7362a741edd30913fc7f01d794": _DIRECT_XML,
    "d799d90a8b2f303cbf3c901d992bbb3ae943d6f077d8860e26e1752059ce1722": _DIRECT_XML,
    "c37f075c1727cd5774062970b3a792bde015729541778a6b0602c4440495a840": _DIRECT_XML,
    "4583c5d3e9dbc3607f2c58709af80eadcf99401c6c08b5085b265a36e0d07f93": _DIRECT_XML,
    "7756a0a0b1334564585b2c17a545921a4aeab163dcd7c1fda697072cea26de87": _DIRECT_XML,
    "48f8e629deb08bb985272353cf0190a2e026e7d8fd9da06fc1fe690bf7386110": _DIRECT_XML,
    "4082067b50234a8c59996e388c2e55d0b79c0a36aa5a57601d2edb491d6779a2": _DIRECT_XML,
    "103741ca28b5ce942860c1291a147c7d4363fad08c006ae600836fb4773d4a91": _DIRECT_XML,
    "c05a85afe80ae06c28256d2acdd45b5f86db85a97984b612ae8c2bc8391b252d": _DIRECT_XML,
    "0287872ad8cae843a7f037a619c804ce8fb60ce49c3f0b89a195d34d88b9e5b8": _DIRECT_XML,
    # 005G0244, 2022-09-22 to 2023-07-01.
    "a60ec95198c0a5683012fbf5cfac6dbe46df34d1ebb5f8465864daaa538724cd": _DIRECT_XML,
    "c5cc6b699b701d58021465a66bda162cbdbf467cd2ef573158b28aa2b77fdd6e": _DIRECT_XML,
    "3f7af1f66afb072257e0c1fbb0ca9723246d850dc968fe97bde40e887f340ecb": _DIRECT_XML,
    "7cb0bd8f77dd3b5aa58e5fa7b1e7af6f87c95b638f561957cdf2896573585bf5": _DIRECT_XML,
    "b2bc1d0eef5d00d249cbf3d9de1952446537a1229f573ef0cc450580d8b2a3ca": _DIRECT_XML,
    "2fc0268a9faa2eb3cea9232d81dc926341ec7da16e431bda6a7aa5d3b0d650e7": _DIRECT_XML,
    # 005G0246, 2007-04-03 to 2010-06-16.
    "ee33e1ddcf9f7e2685d81f116cedf5000c4f6b7946078c3628092dd6a6219dcd": _DIRECT_XML,
    "6221f33e4bbbb14297885585c681cca31df61d339b24769c2167f3ade6fc4045": _DIRECT_XML,
    "dc82a40f090a2238cf9904c0f181d36b3c2a1501fe71562b7973e82376641b25": _DIRECT_XML,
    "715520e0c9fd46fd4efc9ab6330004a62fa023fee91d9871c904dacc1cc9c479": _DIRECT_XML,
    # 006G0237, 2022-08-27 to 2025-02-09.
    "d0924bea207b988de6bbbb5e6e44614fe5175175daf7ae330c8cc6a6cddfb3bf": _DIRECT_XML,
    "d2d438bcce639cc29e7d74411def86d1f1103875929c53582dec3bd2fffffca5": _DIRECT_XML,
    "1e69c70f52cf4a8ac114f4c7d8081c903fbc21c84b624bae5f952404288c65dc": _DIRECT_XML,
    # 007X0246, 2017-07-04 to 2025-03-21.
    "adb766c01d9fabec2d2db95e74d826937b0392eb7094af306faa142bf3902dbd": _DIRECT_XML,
    "9272edf9185820eb686ba889bc55f36ce3e1354e9e378559a8df5c845a768ece": _DIRECT_XML,
    "f42e2d26426b7d2c896d63d423fdd7f0450d842ba7350fcf2dd7e1024b9377c5": _DIRECT_XML,
    "240d01e431bdb00dce8882d3f8afd300e49c8ca18b463d5da764a07d1f076622": _DIRECT_XML,
    "3531ef1154d13fc7127ece77e15727f8439df73815d575ab26e1ca50a88ee553": _DIRECT_XML,
    "cd98d5ff488523c0b7dd15fa91dad5fbbfe673176b6ba579f9375c46e75e733d": _DIRECT_XML,
    "c4a3faa2d91bde3d4ff342329d020705c7267f98ab5139dbfc5eba33e4f7a601": _DIRECT_XML,
    "b63e1b17399e70156c19a2c3153b936be0c95cf4e7e3fe3ddc944ef2ea32bbed": _DIRECT_XML,
    "18a16bbaabcff1e5275684601dcdc34b11094e17fbe4b414cc3f5ebff34bf428": _DIRECT_XML,
    # 010G0027, 2018-01-13 to 2019-01-01.
    "612f320a45e61935b47a9a1c8ef88ae3533b3ee9e279024bd085698ea4e9e14a": _DIRECT_XML,
    "b99fb6316e27e861cb9e8674109e1546753950219dedd0f7216de3d60d3e589d": _DIRECT_XML,
    # 010G0089, 2020-02-20 to 2020-05-19.
    "5d11017875f35eb159e85e528875448bcb5f871730e46f6df2b258d5a76777c2": _DIRECT_XML,
    "364c400217b77b018b0d31af6a411e5fbe8c472c14586a63925b5a38185700c4": _DIRECT_XML,
    # 011G0067, 2024-07-14.
    "f0c8e59bdd9014bcc766a4edfb82f4d810fd64530bf5627144502af4ac2008c2": _DIRECT_XML,
    # 011G0160, 2014-09-12 to 2023-08-05.
    "8731fe6b952102a7f90e0c4826db084684e29b944c2396054b7049c2eb4b72cf": _DIRECT_XML,
    "a2fe37529f6735337976d2de1a872818fe83830632d782809403e203e00a29a0": _DIRECT_XML,
    "a25eaf3b8ac5cf6e6ff282a24f461868b7d2cd61c7f1b2de403eafac344a2d2e": _DIRECT_XML,
    "aca2e3de973f2d8ab5d8ea5d23e78a8b4af3a15a02ff05ebf14957a02fe8d384": _DIRECT_XML,
    "a019b8a8ebb00c4a5fbc024f1ebe79bc039157f4e61b245b942fa27ef3a56be3": _DIRECT_XML,
    "90111e20e3b97c4cc407d323749f871ee715f4be5a700b6677c3d86f03b29eb7": _DIRECT_XML,
    "cae0259014928d5ab527c2619744bc3d8036d7f0c4a6eb19028f7294320a89c2": _DIRECT_XML,
    "cd72909144dd79b5f675a5e3312f6e1f873ea87ca23a4367e9f1e9237bc40190": _DIRECT_XML,
    "f0750978f5780cebeda59c0ec4d7849eb3ef3ada2dd1f7bcc66820dd4b2d1737": _DIRECT_XML,
    "11cc662f17a9f4f8faefbb4251661edf73a67466fa1556f6fe340c9cc9a448bd": _DIRECT_XML,
    "90c7ca839299b95979e848fb0b5685c1a39c8305ad76678719727b5f3a7fdeab": _DIRECT_XML,
    "d1cf9522dfe7c6ae4e9abd2afbfb8fce4895fd3664b6a5ef826d7a156b82bc3d": _DIRECT_XML,
    "4bfaa552b3c07992862afd66a5ab531902bcd52965584f992664a92c963f4256": _DIRECT_XML,
    "e40bd13f88d4993e2c8900a1c03c47f9a178d041f6691a40525f1c20e1e764d4": _DIRECT_XML,
    "8ddb15d0ebc1f1b775a33c85e14e00afa965e0602f89531498ef9b5a967a1cbd": _DIRECT_XML,
    "32629ff05625cab9ce7dfc40243374136d903207d3eaad21ce14945275fa474e": _DIRECT_XML,
    "6038385373480607e88be501904a63fec2c2c8e135d30b7981fd71ead4ac2638": _DIRECT_XML,
    "8ba2aceb679526deca5e6fd0633abb38e32a0e61a51b726933c5785b8f7aa425": _DIRECT_XML,
    "184774c60a8e1e32c257fea00492db22bebbdb940335c0e5fbb914e01ba4c892": _DIRECT_XML,
    "46ee4525c34200abf39a7b1201e1e4267838049e44ffca10ee854bf2b51dd317": _DIRECT_XML,
    "f2b040bfc114bf5a7c46309757a1e66bdaac827690cb2d4b8e4287097913a14c": _DIRECT_XML,
    "e57ce11a623d8914ba05e05313fc42036b769f013b1b5f840dc22bd4d2310f5c": _DIRECT_XML,
    "d683a5d4aabc5b579ab43383715fc4295bf24177f22b20a5768c3f338b81f577": _DIRECT_XML,
    "8b6f6021eff02d6acebfd01dcd284512adc8cbc56dcf56003f111f3cce9eed94": _DIRECT_XML,
    "2dcda149f1321dca488ebbba00358247a0e0f285fbfa251cdadf484fefa53a14": _DIRECT_XML,
    "8eb9365ef41878dd8b742e7d7bc75c3ec16f4b811afab861ecd6ad01e0bd39bb": _DIRECT_XML,
    "e08172c6dd13ff4b1b51969d92c0160e17bb83e6a28fa7eb7c90fac10673482e": _DIRECT_XML,
    "f8820d07f97b05d26e97fbebf646ab05f26342c595ede73b51ef44a4095d09f8": _DIRECT_XML,
    "a201ed0cc3ccd812fe39fc22f260c8ec575404097f97de6033ba3c90cd57fa75": _DIRECT_XML,
    "d1d3ea3e616f748700436cb6b5fa66c8c0e03ae32bc0d8b2167f744911c04b37": _DIRECT_XML,
    "543d9dd890dd5d9ce3aa700dc9b5c8554de794d5709be2189e6f805cb4b5d6e7": _DIRECT_XML,
    "61779ab19b00123e7b522db09697843be4e8b5bf29542465ede76c0e23fa85f1": _DIRECT_XML,
    "6dafffa8a1396fe8c578e66f7f6204d3a2c7acc65cd1cac1dedb3c4cfcb76833": _DIRECT_XML,
    "926a97ec6d7439510480dafc0e880e2928c44787e883aeb8e15c0ec01127276b": _DIRECT_XML,
    "acc19a3b05ea7db568471c2f64ae0d89a4d90202d2b5df7a771d0a8f5e5d7833": _DIRECT_XML,
    # 057U0003, 1982-03-23 to 1998-04-23.
    "56a34f670c2b2e05ccac3bf81e7e01a5d2f2512d2db19276bf8f8944345a68b0": _DIRECT_XML,
    "8092ebf626a32853d3c943201a77f1ff62d8dc33300a14b09d282f613ddcd9fa": _DIRECT_XML,
    "0bb2146d5648482856a928f8443563732e616bd9a58c92d7a3cc4ed8b0320611": _DIRECT_XML,
    "ba58d1ffbee2b3559024fca8d2f19fcfd8ba10a6884901ee483c7c4420e8c2e8": _DIRECT_XML,
    "25a8d2f9a86a435479bf0caf6424db6ba458081d0585d5f325d65f507f9636e0": _DIRECT_XML,
    "e11ef603140d30fb4817a0903ec693d057129027f9dbb3d69d3e1d5c2814a22d": _DIRECT_XML,
    "48a3dfec310b94c76bc1d674f7493901e876e254969347b38d4954fd69f58ba9": _DIRECT_XML,
    "c9a858206ae5ee4eb9c34e164cae5510eac39d6ad5ffeae9d9bec306e5ade622": _DIRECT_XML,
    "1f8cb7a7b8c3ed08b948b7b1cb06d0d1a7b6e3ed6eac4f3c72342c52a492c063": _DIRECT_XML,
    "844feb759883455f27b780425273aed868039720d71c615b7c7c7d216ba53e8b": _DIRECT_XML,
    "0d4c889c375225bf2431aae213d49922379d04368241c174a4483c8d7b695c04": _DIRECT_XML,
    "a26140a25095266b34c9656dc948fa2ddce98bfd0fcb787a3256680d19949b7f": _DIRECT_XML,
    "9a3878d39e943ba5b6d338e8ad958a2c86bf4bd75e29c09c64d8e561df074e58": _DIRECT_XML,
    "439ebe7b5cf4f8740fee43ea7c15a5f0dd0d0c433359082dee21aabd46589ce6": _DIRECT_XML,
    "dd60751c8423ad76bbeaf3ba3b313653e8869e3e1c6f8a5dc6333936a4cb3ae4": _DIRECT_XML,
    "7d8d0459e37562c085b7c6ae75bf21d7cca03fb86eaf71b6ea28949ebd0467c6": _DIRECT_XML,
    "e7e9aec052a65d1c32ec4424f3d390f8525c7bb8e1cf606ca6a3f1db65844553": _DIRECT_XML,
    "47f19ee042bb409ef3ad9b42f9102191392a55c69a9ea2d8ae49ffb1be963099": _DIRECT_XML,
    "46ae74963813693f8adf4c7a094800f8231f2e74f063766f622f08377d2110b7": _DIRECT_XML,
    "adcf4939aeeb1846880493160017a6f6591019cfe86795074fee6c362dff1970": _DIRECT_XML,
    # 065U1124, 1970-01-01 to 2014-01-01.
    "8d3cb24fd0beb7803175677f90a67d9eb3421456085c3eb2411f555647c47756": _DIRECT_XML,
    "6319017440ce7c50f7739c512dbb172f5efad03a178b669bb30841299cdaf3fb": _DIRECT_XML,
    "521efaa9e5429d38f7705a57a6627771253192de026b50e51c2b81ecc8e7841d": _DIRECT_XML,
    "738bc68b98f2b68e3bd5d6b548fe646fbbc3255fa460eb28f075bb63d6a2b89b": _DIRECT_XML,
    "0cdba039e0734cc6b3c25d79bd8a8d7183ad40a63325db2f2cc1c4d414c19211": _DIRECT_XML,
    "5e65b8137af3937af5d24933ccce3390661911769aebc9585b6f92718c34c506": _DIRECT_XML,
    "7543109d7ecc974646393a5958578f17255311a1cea1f3d94218f3e74bc35015": _DIRECT_XML,
    "632a30b4b473ff92dfcd02e8deb9412f73ef73e216b24b4b6b369f5b832fd61c": _DIRECT_XML,
    "616681c03e89b31dbc83842fe9140761f72e4e5244491f3d57aa562c27f8a175": _DIRECT_XML,
    "94cf1462ac339dd94b7c5ff8120bcf3d360feba3a8ec5e78a982174f204be099": _DIRECT_XML,
    "ff4b0bb0532a07e3873205f019271ba0f46479556de66c6708f8533be8625aac": _DIRECT_XML,
    "197829e95e58c5d56054735006ddd2577da66d4179110133fa95ae32a264e9b8": _DIRECT_XML,
    "8b19ba6b1356dcc11f103b2e82bf1d04da17c939c5aff3decca6c8bb517faa7d": _DIRECT_XML,
    "5a419e9304e9adda4e87d085be41891a4db5fc5db0a905ca66676aaad5b921f3": _DIRECT_XML,
    "3e94b6244d88af27f2157332bab83601cf8270315887c38fe72aedfaae13e9a8": _DIRECT_XML,
    "8f0684755cfb61f12392e068f995a5e4f36895f9bd5853f4f26caf43a6b542ce": _DIRECT_XML,
    "caf26751b31e132dbdad7d6969fa2533f95f475a1a9fd7456edebc2d105bb8d0": _DIRECT_XML,
    "6b72f16660cd217a946ddba87cafb2a671febc9d3416961485d5554ec20c5bd6": _DIRECT_XML,
    "bb1aefc64ac2f9038a099e9eaeade455f3278e833b114f72cb24a50b422e999b": _DIRECT_XML,
    "169f2da75483c1c00bcc69fefe811e326ce8e4de9730750b014ab6b5ceee07bd": _DIRECT_XML,
    "ba1540ad404dc97327a9697fab6af76e6db6d6b54983c3886fc977e6069b6e1f": _DIRECT_XML,
    "4065045c6d3f50cc9312bbdb491df5d7371958e0d9e0809b444c224308474d10": _DIRECT_XML,
    "57723e4b38986897a9e1fb2138ce81f8a51cdab69793ba4944dd67bac6093ac0": _DIRECT_XML,
    "58ad3b0f97b41211de21d529694f7a2b7df02a5eafa381bdd30d23c7326c29c8": _DIRECT_XML,
    "6a8f047cc66fcb2a8c85fb85414644bc7790caaf1181c607c99e3a6974123ae0": _DIRECT_XML,
    "b89dddb9da0244c102c68221f9e87775558797d0521378d20f9c9f5d7fd19b33": _DIRECT_XML,
    "5efa66b1902aa8a54b151710b59069a6730cfeed649cb7ec52c74c9708e1f43c": _DIRECT_XML,
    "e720617c52c733f986a6e8bfef196d720ab1e90d915390aa44d809650621e537": _DIRECT_XML,
    "cba43947f19d74575ad43ac1324837871bd021c4f247a110da65341c1fda5f86": _DIRECT_XML,
    "f65e40fc47d4ce448ed58e4dfa158f4f6d733609abbf8599640aa9cab66b34b9": _DIRECT_XML,
    "accf60d68cf7f56f242b9976795bb83950a3d047f03dfb0533ac36a46a129bbf": _DIRECT_XML,
    "d56fa93c1ac3c19cbacb3c818bc7378a6f461f97046c11b16fb3f768a82d3a45": _DIRECT_XML,
    "b6ddef2d0cde8fe5797922919252b8edc3acfdcbc917993cdae369b03af86963": _DIRECT_XML,
    "a3e6823e6fe498bbc49d76ca4b91a59f6ab5a2e1c562b5828db0e948d6f59ee7": _DIRECT_XML,
    "35fddea4b0a41f5c22f33810d6d63bff42b3187505da4e674fde5e75a37fef89": _DIRECT_XML,
    "5ef607ef59193c6786e99988c72c8c9f781e88683d0c2add71e006d4e7a297f0": _DIRECT_XML,
    "cf3fad2a7d371c14191ebc302b69e22413c6ee792251ca414865db78d5ebac02": _DIRECT_XML,
    "b848d678da0931474ec3ba994b5e1223b4b361fd6b459c5b91393c1e4ffa3e6b": _DIRECT_XML,
    "d618747bd420f8e812cf65bfb245033d6bb365d5a17b850d4b1cb7a75099255f": _DIRECT_XML,
    "89c8eff11814ae128b030082f17c34ae043206d61a0a531107cb017373af48b2": _DIRECT_XML,
    "1912f8528f73fc12916cd0648df417515d05337e64b4a7026095c72601a9dc5f": _DIRECT_XML,
    "39c9295fa8c4a59233024dddd3bad1bba539de12e94d7bf0fedb59938c503657": _DIRECT_XML,
    "c49a6171a49611a2a8510149adab98fe07f2579aa32aa0a8dfa3526b99cb0864": _DIRECT_XML,
    "1b21f05ffcf061e4b8ac0eb69e6312ae364275edc286a56621634b4a943dc793": _DIRECT_XML,
    "d29d69b74be2b080ac14f6ecbc577f601679a136edeb0971c0938b36821229df": _DIRECT_XML,
    "1a5ef6a5e05978e1df668216080278834db6ed056c8005ff697a534ddb3a1835": _DIRECT_XML,
    "ee01d52a684a1facb8f0ad23e963ba7d93f1c68458a5e4d97b16774d26ed65f0": _DIRECT_XML,
    "6e9f1474bf5e205117d732f70c057dff69192c3e22f02e896b9ab5bb3a2d9105": _DIRECT_XML,
    "c6dce5f15f980f7defe28b8b602284ed36765802f39a89320727e01058a6ed11": _DIRECT_XML,
    "8d187d48a0ceba8fd799ccadab31258dad0eba6e285a75762170407d638355a2": _DIRECT_XML,
    "78c4e41992219f541e95424fcc223f3251b664a2bf792b1d2e3939b47cfdf0bd": _DIRECT_XML,
    "328034e8a500729d39c75adb5efc6fa664da0810cc8975bd2cfb20ddc082a35e": _DIRECT_XML,
    "440f27018a04557ae141f373f8f20cf0ccd4d8b5ef92f1c51b959cc44cef94cb": _DIRECT_XML,
    "3a7984f04d65173a4c0edf19efadf301436f7f4992af4572ae1d114a766648b4": _DIRECT_XML,
    "5edb4097cb7c3e21359b66d24c47cbc0555ed945dbef9c86472164432116dbc4": _DIRECT_XML,
    "2096ccfdef00895e5e839fad983bce61d68564689bded63071683f18964ae178": _DIRECT_XML,
    "2088b5abded21825d0f3a7fc3e71d4413d926da1aa2e01e83dfc37a1e62a37c4": _DIRECT_XML,
    "21a0a7252c8331fe0510aa2818cdaf40edd8475306ab197ae2ffb8c376d894da": _DIRECT_XML,
    "13f5e3030dcc00f659559c5769c3a6303ca1a579791b0763f17f3b5ff2da1df6": _DIRECT_XML,
    "0fc9c3a9118773b5f5ba03c1c1c434cedfb75dbe4750be855bb5aa631c9559d1": _DIRECT_XML,
    "2dafe063e9e7e0e595146eca68668a3e5d947047837aa9f9d8dcfa91ea7d222e": _DIRECT_XML,
    "3136fbebc1651854896d90303d72911f8babc98be40c11820823c158d3ccf54a": _DIRECT_XML,
    "d30892db8098ee71723a54379f4e6d0d71e20acdbd52caf46a5d2988ca174972": _DIRECT_XML,
    "c8fb418679d0fb570f44e773c8a2ec4afd79f4e426cba29bdcfc5adcbec49a88": _DIRECT_XML,
    "b3be59875653baa25b5360ec4fae2ad1859e30a2c1a1034c35132e278730c9f6": _DIRECT_XML,
    "dedab72428ea2ad434550c61cc79e7d2f387dd2a8b132fd629635b2d120dbdef": _DIRECT_XML,
    "5ee5cd4590b253681f2a57d6f75d086d71cab0a58ed726f77aefa025c8856378": _DIRECT_XML,
    "63027ee118cdc79851b16fc49cbb5ef095421b83a87c60eb24c365ab6c1707e3": _DIRECT_XML,
    "052e3dedab803832494234a5adba6fa6794eaa79360c9b1a19361a80877ea646": _DIRECT_XML,
    "c3189391dcace9dac18de75bbea16f0c177064319af8ef84b5843e551927e9ce": _DIRECT_XML,
    "1b85eec9aa8b80fdab3fd4f77454c8c0d9f3c9de230014c801ed6ebce8572d6f": _DIRECT_XML,
    "6a783a78e5f5bd7830a036465586d37043f50d53dab5ea8aaeafb79d00a0d7d0": _DIRECT_XML,
    "f7f52b0634496dc1caab63ed9dbcb75d912b5277dd37a1c4761cf3e9c54b18c4": _DIRECT_XML,
    # 090G0384, 1996-08-17 to 1997-08-01.
    "379dad823e7293e1823554a5ce3073bcfe14ecd3a963ecb63676ef17f15d7087": _DIRECT_XML,
    "89cc7d651a97700a10a57c2171184ad17010c4248c7cd77f3efcccba1c697928": _DIRECT_XML,
    "02fd4e2f52a07fe921806e10c356a1df8ff90c9ea48b1c23a79bc77d59edffa1": _DIRECT_XML,
    "8b82db96ecb3bb23dc1f1b047d98fcb15bdc146f3ef2e05bafb130d956a8fac6": _DIRECT_XML,
    "1822f5eb9da8991725fe54a2b6ba3145cebdbbb42c164b1b8f2257afa8fcefde": _DIRECT_XML,
    "38ee9e7f81249e7a49e5e8d2b9de766ed45fe211a9933d80900c3286875c84ab": _DIRECT_XML,
    "368e643672f7bfc76ffbc046a17265ae18da89d06716d35f190f33b6af4dbda4": _DIRECT_XML,
    "cdfd4d0a1feb8ff6a6d2c162f215fa9469d00587c5f15871af7668b30090468a": _DIRECT_XML,
    "d07172eded914eccc1295c6491c7c1b9e6e33928e6c50284301b44e7801081ad": _DIRECT_XML,
    "f8e78d403a6d792eb4841eb470a67d35411e46ef53db3d94ae6df3e84d9ecb81": _DIRECT_XML,
    "0ba79efbac977de0231a52194b196e5d1d1ea035431d283d716586db50100fac": _DIRECT_XML,
    "452bd9fcf700a1568f445725064f07b0508aed7298d49f4bc7a1775f38da22a6": _DIRECT_XML,
    # 090G0385, 2024-06-29.
    "102342d1e9e10276c9bf23c4c860a261a3a15952dc7c30852d274e2acc01e884": _DIRECT_XML,
    "3f5180e8453ef2fa0e06919d59d3adbd42a0234efb5954a7614a48e2971df3f8": _DIRECT_XML,
    # 092G0306, 2003-06-30 to 2013-01-19.
    "c3a511a980fcc83c96ed966adfcbdcedd050984123edf7764740e67880d47f85": _DIRECT_XML,
    "e480d03f74ae6b7cb431dc75ecb173911679b1a7084fa0b16fefa949f9eea830": _DIRECT_XML,
    "3a52191110974804fa3f0f9d931f25b0d9109cd07114dde8de28cfd762e951ff": _DIRECT_XML,
    "a85f0a97c31c2ba56e9a96ab4491645455d6f76aa064aaaf844cf5f76329cdbe": _DIRECT_XML,
    "4b2293e1de9259811bbf5398211ac319e8e8649a0817722cec023378f66aa367": _DIRECT_XML,
    "5746bd7f26ab6375626cfe741fb30217fabf260399864f764798c636df9bf4f4": _DIRECT_XML,
    "12bb83af3150949ae4669a1bd914033c24b6e4b528c8b04b9b708f18125aa735": _DIRECT_XML,
    "a96a5a8e36ed57e2b23d110a42b05971e9f5f139af1dd624789b0d9ff8220cd7": _DIRECT_XML,
    "500754d9ab4c35a13ddd7ab615399e4760d99c1623337ee68cf6637148dd4d23": _DIRECT_XML,
    "610b5bfbfcbf296db47408aa9af89cc584ab5c7d7e0a15a828f672265a80410a": _DIRECT_XML,
    "31817d3efb20e519908e5c1b5bea01799fe644bc83c626cddad08e95e8df8da5": _DIRECT_XML,
    "a8b4c37e510416d47b6b326397445ffff71a972c4faba4a4decb621041553824": _DIRECT_XML,
    "57c74ae3cf2df81aa73f610b16a21478b523a51e18fc1271cd39c37eb3dc093e": _DIRECT_XML,
    "591b44febe7616529509f2de6162e5b520f51fcb37cf9baf13cd08a1945931b2": _DIRECT_XML,
    "59bfedc899447f47347bcb4ee3bcc8f3ae6fcb1cc86875e2d6dbf9993ec6b143": _DIRECT_XML,
    "f1d714b6a8ccb65c61dfb646eed7878622bfe17e0a331c900bc3d787cd2f3405": _DIRECT_XML,
    "1eeeaea908499aabb75c09cf9f9ec3283861575272f0b9f37c9d6205d1e8294a": _DIRECT_XML,
    "820656eff71943777933d6fa79361b520eb59d89af3c96356057592ce80b186e": _DIRECT_XML,
    "0a41a761cc34b208fb4309790d9afd52187de0f752b9355d63175eb7b6810840": _DIRECT_XML,
    "903c8188980d150e32b042af234c5ff3eafbc2ecb0c6f74da6ac564efa620c5b": _DIRECT_XML,
    "7b5b76bae996a9d3fbfd3e20d126928cb000ddc998ce223de7ce9b5f8f7c8830": _DIRECT_XML,
    "987e7e89a262a6b8bd1289f5a07f4f62a4326f596b3e3dfbcdf464199f6d686d": _DIRECT_XML,
    "1b48ca356e3a3011890f6953396119a5f8c919b287bb041f8e01050d5cb6f28e": _DIRECT_XML,
    "cd37d289b468689f8be021ec4c05599ef8c59c5792b3dcc8fa30263f849e5d96": _DIRECT_XML,
    "21ce9138dcd1c20ae18267aaa730a138f856f7d87eebd4ff6e69542c52f9fa06": _DIRECT_XML,
    "b8c8461a8f0e4fd27402d0ade44071ad9d2a1a499146ee8d46b2916c619213d5": _DIRECT_XML,
    "ad1750f2203975f4f856b3f2495b4b5ecfac77d48a318a6260f8e646af76e447": _DIRECT_XML,
    "bfbaf55cde77689dad61606a9986c24b98cb4a495d2c7e0833dd84fb5737e80b": _DIRECT_XML,
    "a09d47091c86271aa71ac70f57a03ad54e531ed3307509aa45200b21a252a84b": _DIRECT_XML,
    "c9423b631881cbad7b1b7afc8abca18fcff9a3f1ab937c06f573cc816e0d5af5": _DIRECT_XML,
    "2820bee5af1c405f89a704439d65f60bb21ec3a4be26c2b2bbd55b8de6c8ca56": _DIRECT_XML,
    "33126564c79b322709f135af544db5ec5e2b30536fea723d5cb77b2166383c3e": _DIRECT_XML,
    "82fbaf900fd0caa30b9d269fbe67b3434a7af8279e96468d240d9b1035861f3d": _DIRECT_XML,
    "a5ae9c2efcd682ce12c067bf20fef00cebc1ffb4884ac1eb7ea0264dce25d314": _DIRECT_XML,
    "0b459028037a64a5c10dddc89e4dcea9a90fc95e345746ac4ae2bc6d4f29b77b": _DIRECT_XML,
    "6c5a59bd4898d2c670ba12af45b39c0ebe721a594e8c81ece36e8ac84f47c48b": _DIRECT_XML,
    "b62133aca600ff15d38c26b56647761f162e3b71a810f95851fa5898ea67163f": _DIRECT_XML,
    "e579ca286245838d70d6fa67dc7e3beb5c496fbb476bd060c7538deb2abcdcec": _DIRECT_XML,
    "47a17bc650f80268d90c4af9a35f90538079a08bc27a179286d08b9eb4dc27b6": _DIRECT_XML,
    "b11d94adc67d94100ebe16a585d49742f15e7bbbec4ea4c9b24753b2d9854b3f": _DIRECT_XML,
    "116ade1b402131aaf35b1f1d3676e465c06fb52579d2c64fa538a6e65e396501": _DIRECT_XML,
    "833a37cc82be5d36ea05bcb93371f5a68779ed56cb61c3da32abcfcbbb76bd15": _DIRECT_XML,
    "207f60e679c94cac2a98983ad6b35f0309c8074bd9f0ca0304e929736e72d82e": _DIRECT_XML,
    "da9774c49dd90cfb94139df6faac2810ef2ae8437ed79d4d1ae1f2691a7c4f89": _DIRECT_XML,
    "bb4de6a8524ec65c05827942a53518a83bb7b0996fc0fa4fd40ce69e0392730a": _DIRECT_XML,
    "ccd7115452d533d4bbeae73a096c189d0228ee0418e20898ff772abd8e79cefd": _DIRECT_XML,
    "45b0c7b209cd8d7e7f215d1ca7ae2fbed5ce5ded105472fb4ec132df4bc012df": _DIRECT_XML,
    "8ecca680830abb586c5eeea16e17903a834d6ebc2c9341346bfde75bab473879": _DIRECT_XML,
    "56bfd68584e636c2751981ad787352970ca64f7ba4f2894df0509d35ac443a50": _DIRECT_XML,
    "7aa304b016b7dca4f91e56e7a4897ce7bd32b83f81407db0a7c3cda1c4e7cd18": _DIRECT_XML,
    "7141624a578d9c080619feacdf359717220613bca09d2ae20c09c35b25879535": _DIRECT_XML,
    "e6a5139b1f105a048b7de130cb9b9fb399570ecc4f5f0bc856450b8ccae5bdcb": _DIRECT_XML,
    "1a83840a481a57144fd24f0e263acb5793d645bc9f87c64341b9bde3cf05fd3c": _DIRECT_XML,
    "f28398924ccbc033fa58cae314cbfe68f592e4e359b649c2352906080fb328b9": _DIRECT_XML,
    "4eb9a64c33321bf26c599b1ed8e1acb45d16fb72a81231fcf3b69cb91577bee4": _DIRECT_XML,
    "e00d17861e67ad73b870608a62e3286281625a5c31d1b23e5d08ec2e2d860cb0": _DIRECT_XML,
    "2a19ce14d3ba56cf30e491d6515eb4ec3999527e49fc151d5ed64c1bacfd9d2c": _DIRECT_XML,
    "886ad4f5aa2eca086c6aaa0047028fab479342574383d02cbce80c8976434f84": _DIRECT_XML,
    "67bca7340cfd9a63f352c3baf759e02ec9dff1d61ef7a9b57cf5979741fba2f8": _DIRECT_XML,
    "e57b5eaf8ba6805505fcb0427f0fb2731c65de0e4d3da10602e99a03a5c9af22": _DIRECT_XML,
    "5b143d1218036d7354c59ca852d50bef670c02958a97e631a4d07dc7bd9c831b": _DIRECT_XML,
    "f49a1d7a80436a83ff57085a197bbcb7f38740a78d15bc461b76aa39f6bc6d70": _DIRECT_XML,
    "0fbaddcd807517b95149db31ea9fcda403664b0bbaf6204a1873a3956269f2fb": _DIRECT_XML,
    "d18bc22e21f491caa3401fa2fef538354db36be7b6e104dce0e65f452f454cb0": _DIRECT_XML,
    "a57c98b77eb056acc562e339f3ede32f8df0cf380a62834ae5ed48b21a2ffff2": _DIRECT_XML,
    "d453ffcccc3dc1ac93c113a5edae28a36df19525be87b982ba2ed75865191531": _DIRECT_XML,
    "05e3a675a1387296ff151dd9cbd964c14562749d87a3cfc11ba29e9a7e90aaf9": _DIRECT_XML,
    "483fb1a268356f661972cbee298d6ae38a0c1bc6dc5d16b9b395b0b086827c84": _DIRECT_XML,
    "10a19ab1311fab9efe4807eac8940814335cb933d64b4405d33623a6aee6c817": _DIRECT_XML,
    "10af4821bb1fdce712be62cd3cdcb6b5dc000dcd48b80b3b82b33d42d8a4e43b": _DIRECT_XML,
    "9108feb0980e0a92cddb51636ba2be31a6fe617100efc2208d3698a4a4f92aaa": _DIRECT_XML,
    "caaed5330dc38651d2483cba935049890d0b8180700d90c3d697dbb22848c2d0": _DIRECT_XML,
    "40a02158218c023307f5728d7509acf49cfd9ac8c36a7d44e48cd3d62e25a6b2": _DIRECT_XML,
    "45bf4119fce76e254bb54cbd3f2a66b1be0aa2fbd114f7330c33dfb3c6b3284b": _DIRECT_XML,
    "7419eb5d101cc94300396a50688691ed784d6bce299b4baa85eae0c1d0f55161": _DIRECT_XML,
    "7bc0aa6eba96ac03e5061dc780f68fd5c8ee5fa381d8a61726feb78d9cac6d11": _DIRECT_XML,
    "9ed5de03ceabaee344d2248aeb6ce7eb8e6ce65d067abb5681178dc49fe8d19a": _DIRECT_XML,
    "b7cdf295dc12969fafdd8a6cbc610788bf8359d7f0ec6acba72c185bb642ebce": _DIRECT_XML,
    "043e18ebfab550ea2c6165e5ccb9aed0d0a7b33ab42d55a96d2bc45ca5175f6f": _DIRECT_XML,
    "29342936aeacbc60e14e2936e89439b793b2800313683f35bd652a555a4c39db": _DIRECT_XML,
    "1221aa08a24da67edf5658eeed747ddf4649f1f812a05e687402572a238b5db1": _DIRECT_XML,
    "b9151fee4379ef4a1e65a9594372b01e6a7620123d4c90902c3b471bc3f65a0e": _DIRECT_XML,
    "41feb6ae962c22e7e5f0ab2e27f6703c6a27cc98b88bea4c25e4887a8b7b40c3": _DIRECT_XML,
    "576504dd576ae36b6da0b18f148896496b1bd008715c0f402c7d0a375e71bd18": _DIRECT_XML,
    "259237ccf05c2a972fd8e9bdaa544dccd1543e5cbcee2fa673dae83ebe41ace7": _DIRECT_XML,
    "db958d00bfbe4e28889d7959788e92002eaedee6d77ea6cf52a88d260d8d2359": _DIRECT_XML,
    "90adf921ede9508e1fd59d5886a2e4f2c1cfb4854f9c48950b16968e7f284bfd": _DIRECT_XML,
    "d5c317b034621906d56eee2f8092bcaae875ee41a1c8cddff646f87818739c31": _DIRECT_XML,
    "5bc0787dcaee87db752e932a02243196c90e693aaf64c96b73592f06f5c8f9d4": _DIRECT_XML,
    "8169ffd342fce9bcb96048b0abcee1391465bbfcdc5e32caf0782b50533583d0": _DIRECT_XML,
    "046fc560f862ae5d8747f968a80a0498affc46581fd6288822588047ede2ec1f": _DIRECT_XML,
    "af9d256a64e5c5188c6a9f78671e94bffb56f5e8bef1bb00cfaea22cf420b825": _DIRECT_XML,
    "0161478d206d78056341d50313916a4337f2fac2c2d0c8bc94dac62da1cd2e6d": _DIRECT_XML,
    "39214e7c38a06ce15cbb5a29dd6e4db1a8b41ece23b552245295e9372e0daf93": _DIRECT_XML,
    "0e0b8d97f5a01cf021b27654c1295eb6bfd8c4d9ea22a0407ca4595c744b658c": _DIRECT_XML,
    "355b7286871503c54679d1b77bee2d280f7487df6b008419b00a4d209f6d4946": _DIRECT_XML,
    "04622caccf0ffef04de1e3416d963ade05cc3f231253d587290dc0cd2a3efae6": _DIRECT_XML,
    "bd53da4909e3d506bc27225e17ed02aec7246cd7540fdca86b2e78f4ff5cf263": _DIRECT_XML,
    "b5c69ce46e9d945b4b10a86e891e0f508e2a0401b20bd9b81f0079c0cdb95ff2": _DIRECT_XML,
    "c30d1b1aac324041ea4a41b7dbbd636fda7d0e39ab4e4875ae02b6865e1bee46": _DIRECT_XML,
    "7985136a71918ac5f033112a2d812992c24f2b654eb81548ea57f2a1bb8bb7f9": _DIRECT_XML,
    "a68269811512d21cbd86590336865a7a9f05fe8aa8848ee4d5728b2c796a33bd": _DIRECT_XML,
    "09f569085f17d3838680ab1793387d2b07d29f53c61182605ff2905700e355c8": _DIRECT_XML,
    "91d8d346478518b1a507e396704a820daeeb85ca8d0f4842ca59dfcbc518fc2f": _DIRECT_XML,
    "45f56e3e328a7251e70ceda28b9559b393edf89e44b875d026a9a4e335728dd6": _DIRECT_XML,
    "ad222ca4255b52bcb5428386cffe35cc387ba39f5408a8de8d7beb9e74cdb32d": _DIRECT_XML,
    "b631ec2f6ac5dcc93072f4cd5a7560d7c4cdf32776f73fe8f3916ccef78027c7": _DIRECT_XML,
    "e85b6d0e9642998ea95503661d549d6e9ee266bd5c350581ed079ac9577b091e": _DIRECT_XML,
    "6a8f8dd0b93c17f3cacf32eff1777296fec92f8012a1822fee8615f81675485f": _DIRECT_XML,
    "c541c117fd83978cb86b46bdd5ad5cc29d39557c088fbca297230e71265b715a": _DIRECT_XML,
    "97070d28ad242fab2cd7003acc9b21e651d9b1ccd82914c25afb25e9cb77ec3c": _DIRECT_XML,
    "a4e3737004928dbc7b63545b3290e241467baae599b83f49485d7bc255d5a29a": _DIRECT_XML,
    "386316b0ab633fa741d92c9723efe3ca7ab579fdf9d2812b4a9e2fb2934502f8": _DIRECT_XML,
    "8f46b77a4573f4ad6b37fdc2b58d313347a5d425ac804abf5fed8537345ac949": _DIRECT_XML,
    "8a45ecc27bc652260e212c678d5678950a1844d4078c73dafe71ea1d7755a8d4": _DIRECT_XML,
    "93079b2ab670c137ba829cf2eb16c42eeee51226fd233bbcfdc7bcd49af1e4db": _DIRECT_XML,
    "d95984f1d697f6ec33d4a61fc561b5dd609ed3c2654691785d09dbb5505fd0ce": _DIRECT_XML,
    "fd7795b53d6f3bf00bc25aabeaf7685fd8792d498c9c0d09ca09a1e108fd1997": _DIRECT_XML,
    "266c7831d1c3a40e4f162bc4d3f7d766f7bd6b59b0eafb7b40f3dc1bbf0376fc": _DIRECT_XML,
    "e7398627e13b132b0e4dfed1c052409489c89b6d67de66df59e133e115c2c61b": _DIRECT_XML,
    "dfec2e4e689be5f2816abba04061eeeb3970a9f01b6f0bd1d857bfa672d0b79a": _DIRECT_XML,
    "f8f1df0c99d54787745645708a31cde8959dd363a299129d3d5ae37c5b5285c5": _DIRECT_XML,
    "43738504d9fa572a934c7bb954f1277de86c9114feabb41f4b909d589b31b1d0": _DIRECT_XML,
    "aa94e58bd6538990eb03c36280bd4384f75ff099f4095d331d280f053dfa77a7": _DIRECT_XML,
    "6b4fa178feb0756bae5ea9886cd0c566f870a8567787e2b87c29b8a69815e230": _DIRECT_XML,
    "c78c719f3064d963d7be327cde89e001af178a57dba5471665a6f51d2e0410cb": _DIRECT_XML,
    "25b2b64826b3386938f5d5c5446f8e81b87cdde45b73c064e01f388d402cc2ae": _DIRECT_XML,
    "cf8de16e666b3d22e66faca37b97355a371f4f177e283525140d6f5aea9fc076": _DIRECT_XML,
    "475457d6e6124b132e1093c9cf47bbc93de011159a3486bbc3d31b0ac5526e43": _DIRECT_XML,
    "8f659971aa14c9b5e8a51c18b50f7da4efc45974ce85b9f781d37c9996d4aa04": _DIRECT_XML,
    "79d25a7ebc881b72f02fe8b9dfc052a6e03916a1bd40fc5ef3bc4962c8579c54": _DIRECT_XML,
    "ac43f99d133281ddfca8b159a9ae14b721e31d42e64d462773470132a4c705d0": _DIRECT_XML,
    "9e6a923509e09cdd71af59c37a3253cff92478112ba4e77a468b710f20039b3b": _DIRECT_XML,
    "c1c9187e1507f1facc5a480a9606abca8472537727be1f0125a2c64116b61cba": _DIRECT_XML,
    "7304efc8e012778daded185186cabcd66d6a918f092de0fea56279b49a480980": _DIRECT_XML,
    "8e60ce6a9e828f2b07e4b224269939e99eee610cf8c3d2d78cbf4d8a3a629065": _DIRECT_XML,
    # 092G0549, 2000-09-27 to 2025-01-01.
    "5fa70351cb961a740975c83f1733ddf9618a2083a79adc492534755f12d73cf1": _DIRECT_XML,
    "ccc08181d4736072dd990c9f3a6e09d44518cefeaf04f1191ce37b93c0348fb5": _DIRECT_XML,
    "961a2d6ad7d413a63f8005d4d5d5dd81489c5451fcb66e81ad42c96fb4a6296f": _DIRECT_XML,
    "79f2a0f8cba20e9447620c7e0e50ff0cfb1c5ad157ff30e038be5bfa1f483ed3": _DIRECT_XML,
    "36813748c4d0f89edb67e6382fb07e7fa66b61479b4c1360afe20f2b843faa56": _DIRECT_XML,
    "12cf2a2480ad495a76b46b9ae05a3fd8ec1c5c0af89238ef1e6dc90d2ba1fc13": _DIRECT_XML,
    "900c0cfc2095962025d049e679db69d3c113f1ff63fc8874526bdc5f1599424b": _DIRECT_XML,
    "500633f46f7b58add34682b1242d05cad50a77b01cf7bde8a95d56128c7a2f76": _DIRECT_XML,
    "048d04cfd93756f518c99da522d194e9b68a4f14d1ccad33ab2a2060c1f4179b": _DIRECT_XML,
    "ed4016ab5dbde1e918f903b119389bf326d5d93dab0c0fe281baa282aa9047e4": _DIRECT_XML,
    "6b6dd6f5f3787e820a5cb77a140dd06d168dc94688163b55099d1f06f0d44a62": _DIRECT_XML,
    "e379051bade7844a94e0c3d8e2e3d89b795a41ef2045b512326189f4b013a686": _DIRECT_XML,
    "2728ab1ca71884cc4994c7db869a1b389a2ec4b0b9b84f146d6a9b3723af4ff3": _DIRECT_XML,
    "f85fb8af9f45bc398cfa2e15147ebc6e5481aa69de69ff677ff95a81d670cb04": _DIRECT_XML,
    "2a78e5cf3d2b2b680c1bc37898dbfc2537148ac5149db9bc43e46cca7c830041": _DIRECT_XML,
    "de278f00f10abc44a667152f95ef7d0f1d0a26fc6b9e8170ade8d485547f2d27": _DIRECT_XML,
    "7193e70962a8d3b43aaccbce3239c3467b9d5ef21bf2fd2c7252f77d3811c7c2": _DIRECT_XML,
    "80c3cfcb81ad9b3a112b991bb44c2ecf7480f4d9b6dd2bd9681197017f169928": _DIRECT_XML,
    "455b39c6e67dc9b53d2cfdce82300ee59fffe3f61a92b4495564956aeaa4531c": _DIRECT_XML,
    "1b5cbf702af13e299797c31e8e5b4cc77160489c31f571b3850f483ddd5a4fc4": _DIRECT_XML,
    "4f41d7912dfa96d75a08a5cbe43c55bda76bda814034b98b33070c33fde8e1b7": _DIRECT_XML,
    "4e793eaacdea1374058b6e9e8c297cb941ece4e9c3cf4a369f46c53d0488bb6c": _DIRECT_XML,
    "7118663dc44c3c03b3bf2dc91510e4d8446df12d2f5f42516eb244520845a3fd": _DIRECT_XML,
    "3e609fb39f8259682449d6b16ed5ae92b215855b271bc79a50a094a85387abb1": _DIRECT_XML,
    "efb1b83af7680bdd764efacd66d83269678d250f64c07608566a8bf2b7a207f2": _DIRECT_XML,
    "b291e1228db943ed1848c64ffc1cecfe5f7b50012dd72c740b37885dc0d76cb8": _DIRECT_XML,
    "d51a87fa203c02fbb6b245417c3688752e8d7dcdd6ce299c0468381e5d1c222d": _DIRECT_XML,
    "28f02800afa37983ba7fe7d4891f057af275a33aada6047ad33c01f7a6ea4776": _DIRECT_XML,
    "a40cca78add827867c0e379fd72be8ef3cea50299f367e687a74ee3e31071c71": _DIRECT_XML,
    "9dd7b8db9ec808fd86df9092a73fec85ded349cbd3205f83d1d5150f1e9d7193": _DIRECT_XML,
    "50c305ef88dedf6933fa5337ecfd5df2d737c1676eb9eb2b53fdb108eb7f048f": _DIRECT_XML,
    "ea10a951f22453ceb526a9d5e4311e0adececbd7c3c0d4a29d262585c5f26216": _DIRECT_XML,
    "d54da6e28c0fbc70d30fb936b9bcc55bf5ab6ef50a9b79426178ef9ba3f2d731": _DIRECT_XML,
    "fa282c79de1f94e8d0d4c0477cebe33a23e22aa099a22c61d8b283db027bbc81": _DIRECT_XML,
    "d3259d9fc43876dffd75d7f2121e0fd2bdffb03450e91b14cf785e3a4a251502": _DIRECT_XML,
    "155bc6db21705a8ff23a054c6942a8a0a2b97594f983ebf1db4c5703db060ca3": _DIRECT_XML,
    "4b6075454e3879d4661f530bbe07e4d8f6973bbd42b7524d255509ea6d3b90fb": _DIRECT_XML,
    "53c6b39c5f1530ee938203a3add1e23498ec6edf7d958d1807609c88bcce9a64": _DIRECT_XML,
    "e2eb4122d2e648af81d6c0183ce037d9e69b5c30b5c3fb57f63727caba240c4c": _DIRECT_XML,
    "e8e278122166414e48fc5ffa99f3e84014febae3f02862e6eddecb106d1a61da": _DIRECT_XML,
    "6f04ca22b6079c5959fa5896e207b6ef5458b23bc4ccb3474be698b7070305af": _DIRECT_XML,
    "dd06975b8b07ce0bf9f216f35ead6abc22d3ffd5776b7d3581223b6e0db1ec00": _DIRECT_XML,
    "c01551996e1d5db9e20fc354983aa38762c1f8f57b98625b115b0ecb5e3abc92": _DIRECT_XML,
    "2938fd4e086b69b4e4476c1b4bf4344aa0667f35883ca744c6b5e09db365f654": _DIRECT_XML,
    # 099G0118, 2010-06-10.
    "de81a4e4d51f0bf949543380253915c952e1204b3084b97a45184edeba28a906": _DIRECT_XML,
    # 099G0372, 2021-04-30 to 2024-01-11.
    "8c43fc3f0d61fbe11fa814bfe4b9481de961389747cd5db2233b078db2cc36c2": _DIRECT_XML,
    "be0dcd01cff478ca19d32e991ad6b585a130c11011de3207afa1d9507fbc2c7c": _DIRECT_XML,
    "0db428214e480583a994f140ffe0c88d67d5e13cd195062041a52d6ed2af436b": _DIRECT_XML,
    "e819ec865139ba256dc109cb38d97bc914a889f04b2c526997bad38073625fa7": _DIRECT_XML,
    "194edeab94cbb7a969e7b23573bfa78e4364bf8abe9a179f07970b2f3ba39de6": _DIRECT_XML,
    "7b5f207b2020154728f5bd6a5ea8325de05bda2a45e42fab37005df404df69d7": _DIRECT_XML,
    "38c3d024f216db02112a822b47dcb39d8bffa8c1166c902c3bcaab862bc5e29a": _DIRECT_XML,
    "bf5bd1450bcabf1945a309b22e1af69aa029131e4b60f0998a29d2d60b3f4a0c": _DIRECT_XML,
    "4aa333eee39713aefb77ff6b941d77a017c6f74d788ac3aeba6bce5f385d7137": _DIRECT_XML,
    "1d98e4b2b6e14f89d11d7c68281df80d99688a95ffb2382b5ae9f79911491c61": _DIRECT_XML,
    "54103feb2133c4748bc076cd262669fc7b97a969e12d86bdcbaa8e5956d48aa5": _DIRECT_XML,
    "cad1ee70bd7ce11ea793652f55760b10c078396f20328e8e1acd9b38e1cb431d": _DIRECT_XML,
    "ded11356459565167706c303c2cda9552f07c43881f9c27851ed06ae939e0571": _DIRECT_XML,
    "8437171c2f53ff99292aff326092b2cc4a569dc4eb922ebc29ee42c5d8361e56": _DIRECT_XML,
    "ac7bc863345e4ad655bbfbeb69c24a3f2c4c7255532ded01740eea07d8216327": _DIRECT_XML,
    "889ce4a50ed68e79fd98229e0a5c3df9768cd18eec4e62fc708ee9ab942b51ef": _DIRECT_XML,
    "90f035650e4938d0db1a7da80d8d9988f4c2ae83d3f358a0599f12ca62c73285": _DIRECT_XML,
    "e692b362847e58009e15c215ebd2aecf007d7482d339d59c964ec3aa7cf2b042": _DIRECT_XML,
    "8b58a6000831c8c95de5d8b1437e09cd9116b7516c5c7ea3a619660781d0d5ab": _DIRECT_XML,
    # 14G00113, 2020-07-29 to 2023-04-22.
    "0ad62d352d74753169cb55f4d2c27a0b84b48e71247889a9bda3540d78c9571d": _DIRECT_XML,
    "460e2ab5def90e2fe5c64ffdfe5ae2124b200ce7010fd5c84d1739425af90553": _DIRECT_XML,
    "7150761e08409a6e2fc521bb3083d73e950358f94544ba07e932cfc1a5144b57": _DIRECT_XML,
    "906e689406bfd3dab22b274096faeeaeb4f2bd34de5c71e7d41756c7f4e94651": _DIRECT_XML,
    "4a09e49ae630f772f83e5fbca9f20b44eacd3a3e95b312670a950728f923a6fc": _DIRECT_XML,
    "554fd99d6563c5f0b5078fa9afeb6479d20dbfb6c92c9f931e3e7793a881808f": _DIRECT_XML,
    "3a7f19334ccc47ec99d7e2461fe5ae039f09fb9dba91178ed50b205cdfca073b": _DIRECT_XML,
    "ec7adefda2a94660f9f8b042684c3761f307513c3777166a7cf6eadb5a2afc56": _DIRECT_XML,
    "26c247bb227bea15bbf7d63b15b4f053f28ef5f8f2e378043cad0735a91dc95a": _DIRECT_XML,
    "70aecab4327752bdb767733850a2ca3614bafd1416fed763a32cc22932685490": _DIRECT_XML,
    # 15G00195, 2021-12-01 to 2024-12-19.
    "4f9d3b6c577a1f0fc15539d3a32a7c1c431e68273cd9e399b455c728834da9c3": _DIRECT_XML,
    "99d31526a20b6b4b3585672a07b21c2ade5d38766abe4f2c527ea69a927b8baf": _DIRECT_XML,
    "aeb91c22ab0d26e0e8e596b12fb91e1caf879653d88fb029ca79ec190296114b": _DIRECT_XML,
    "b4c2c93c730a7677faa1f8c92c4a42d4230f297b29fd07fccd6e955207f52bee": _DIRECT_XML,
    # 18G00011, 2022-07-16 to 2024-07-14.
    "8e08833228452de67dc4a1ce587139a1acb15f66da3db82318f3bd50f9e0e03c": _DIRECT_XML,
    "c196d865c968efcbb147466d6dc53c780324e33c5076e4ffafe450674a903e04": _DIRECT_XML,
    "10b5c903ad8342795238c20b6c4ab3ec495b2f9986e0fabe10572bfd53e49ebe": _DIRECT_XML,
    "46eed1de6024e9135c27cc2a1b20744ee27504839a13c5d0daa964a0a9d5bb25": _DIRECT_XML,
    "6cdc99a34b6678cda42b9ea8c3c0d0f2f7d9eefcbcfaeb5f7100d347b1b2ecd3": _DIRECT_XML,
    "ea275a430a137930fcff1678c1e7b9776d7d4de94f4559e225e6a17317d2d41b": _DIRECT_XML,
    # 21G00214, 2024-12-28 to 2025-04-30.
    "0e2571888e555a6c31d8ff580065dfcb5a68c1e7c3180568a74b0b3c051bf217": _DIRECT_XML,
    "e5c3957e5c26fa67497040d6179183a23bdb743b2359d397ad1c78b58e527528": _DIRECT_XML,
    "042f02c6b7d4248c88cb77b4ce3b30112a41107b94b1da31859739c399f03904": _DIRECT_XML,
    "18ba860a879dbe27fe57fc9807749d5ffb63ff03f661b350913ff49c4d0b27bb": _DIRECT_XML,
    "372c582f45de401f38ee894393d9bdb315c13d45b1c369080b60ac37d435ff04": _DIRECT_XML,
    "586b8d8814674feaae34993d9a244a049f9364e9959839435bf09ac4716b8182": _DIRECT_XML,
    "561d333756775dc297732064a77eb7c83bcbd7602012c9034e229ac9c94cb9a5": _DIRECT_XML,
    "7749dbcd7940bdcfd24409af0c6733a731e7138f9efe266f65f8e6c009356d75": _DIRECT_XML,
    "056713c016f009563044a337915e825238b35611cd630b8559c94065fb3d794e": _DIRECT_XML,
    "7aa197f839eaecbff1d1089a4a71b8db84c43e5b050a68b7b4d8963092e1129f": _DIRECT_XML,
    "69846db01a5d54ccf679bd947621ca687a4dbbde9a79679e79a4859b34fa2eff": _DIRECT_XML,
    "8dc7fb1b553a5517c24fae6af232ca58d56699ed81d9bcf4f79818f539d27ab6": _DIRECT_XML,
    # 22G00159, 2024-04-04.
    "98e7fd06257168fa05a4c02dd8515ae11f2387301b606ca627091080fee5992b": _DIRECT_XML,
    # 22G00207, 2023-04-03.
    "faa0b205eb2065e5feb6c8dea255b42d08a9d9377d3b5eb4f4da96dc4dc1ddc1": _DIRECT_XML,
    # 23G00044, 2023-07-06 to 2025-05-21.
    "7e9d736a1b9a91064ccf49b66ad1aa7d5159313fb4d4e1f0c425651aa294aff2": _DIRECT_XML,
    "f30b5319b06923f4f385c219d05b9b5be1c6616d9aa68bf9e593db10ba4cabd4": _DIRECT_XML,
    "036f064c3be519593c0e16b0671c44e776c30414320c63d8b4621667ddf07d29": _DIRECT_XML,
    "3da76dd4631261d0a8d51cef3e28f6e5c1d43daf4fa7c6590177dcfd570fa4e4": _DIRECT_XML,
    "0c398331ab3ffb1ca9a55da4714fcb34a8aec5023f40aebec71f5feccae712fa": _DIRECT_XML,
    "cf034d55226735b8304153bc32e7331c97b8274abc3503205fa790cc0af13298": _DIRECT_XML,
    "841ef16947d54bfdd2c02feb3f61d69378a9c8e73d40c71b1d4dd8308c8dcf36": _DIRECT_XML,
    "a76326ce9187de78f5c262b9a2e3bc5b13a52cc4476e42cba8f3932a643fc5f1": _DIRECT_XML,
    "1833db8ba9615010fea5d09ab52f5ad571fea0b45636db43167f5278571cc179": _DIRECT_XML,
    "19977e943b1468f70f48d0679ae3f13b1d4a8c6762aa0fefa40633b63b9dadd7": _DIRECT_XML,
    "1b1918ce8ed3125fc0ab5f950f164629a7d64124c515f10d596b5767ef6a5a55": _DIRECT_XML,
    "826a4b44aaf7ae71b1744b9a61a36076ea39669d2bfca9dd43d5ab1c0e4e4f09": _DIRECT_XML,
    # 001G0293, 2019-10-27 to 2024-08-10.
    "a5a72aae3eed1e208235a870b741cd39374d820961be8d70a6f1370a1e93c29e": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="07e9b7352aeef8d24fe56e59600a57e1bb087c837f39d0cd458d7ac25c2c7e11",
    ),
    "9d0f7d802745ae58c60362559a0d03fb5e5e350b29b089feeba032a3cf927d7c": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="7309f4a41a985e4362c0221d59108dae8e986eb2d96aeac07402a1f3e8d187d9",
    ),
    "56710f5b902ee6dcf88fc5ab7662ae2f28ba9da7fc4152e33437d8bc1a982215": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="f02b153b5d39697722aec2b977236da447e852b85e450f9d5b7f794cc557b9d8",
    ),
    "5164d993c6d9f7f9dd307fa4dab5e515bf6eb310d9d61e7ca2abe4d280b876d8": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="1fd3c4ed2734e47eefe87d5fcb8b876fff5fe4c0c99e4c2899f805caefb0bf31",
    ),
    "0c1304ecc9857287a27f49286e27851558a3a2c96acb63f92c066d5a306fd165": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="28bc17f4eb363b1052e71667aefd9780bd87aa4d8676b9c4321621474e406a05",
    ),
    "d366495d32aaaf422f53f982b50f7455b81979222398fcc574edb230048cd87b": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="13f0efac9969c340a654103628b7ec3c9687f2f5a9b3106ed3a372801f0b1e3e",
    ),
    "5cfc88a8f18e75bc81edd2ecb3b8fbcde8efe295a29a40040709dbeb705395a3": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="ddbd1b909c9b62faf0db06ad14038bf90dc1938b8e558a6684af25bec350791a",
    ),
    "45597312f93fbb00505b538a476d73347da1ce44eaba56989a49e24f6c95d99d": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="c6e57205751ff504fad53a47e4ae8bd3a0b3469b31f295bec0ae195df6fd73c6",
    ),
    "05fa5a88765c8be5dd686ecd9fe0953b4cb618b4fbf84978dc227f9eb7ae6f16": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="6d174ecfbc59379df9d499761ae06f8884449252ba35bf4206461890dd596793",
    ),
    "0ec550deb7e8f4d570e8410b9f9e43046ddea6070802d4ed3be5f3bd70ccab2c": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="2938f7508a8152d86760d82565978905134e34d0baf8a678e50464537ae6e15a",
    ),
    "a3abf01828f9c3a27681eb0a677084babe68890a43f397bdc206445f422699d6": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="e86bf030ac16ac951a1cfae79a50b4d8c7a7d83085aeae533c8a92fc80ea67a5",
    ),
    "d208cf4237a9beee27141d40cc9e1eb553031c2686ed2e8d6acb58993b9ea24b": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="06f26f9940175bf48695d5fb1d12738f0d0a1db845db3b6d6d36adaab5880ea5",
    ),
    "f59be01fd94c6a151b6a7bb106f0a028a96df5ea87088257233579811b233218": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="5e5cc41422d11cadec469705edf655a9ac49f1c6a3da8203bd21de4139591752",
    ),
    "2d8bc55a4235e1694cbe28ec691bc917146691dea2168f3ed5fbc813d609b81b": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="73d105cc5f30c2e6438a193ed32635a5578a79e1a01e7f9cd460693daa27ef80",
    ),
    "ef6afd880b280e922ef7e4b497c3198f9e267b0ae92df5d22552c0cd9eb8bd0b": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="0fdb5cae41e87a1b66936f3f892f8c10e687608667b40d79c799ba1a376093ca",
    ),
    "5b910fa1c28a0e823b2148a8a15a166fd75abe599bd1bf9c0db68f54eb5fd505": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="9db55bc9f6232f6a444b77544d711eff143f759810a76458a0858a53e6fc6dc3",
    ),
    "dfc627260630bfd9bf2ff1fcfa7f980d849d8393e143de0d43be4c8bbf45d582": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="eea58db300657c9916654322615638b65f7ed80f7e7249f49eae097211aa132a",
    ),
    # 002G0139, 2011-07-17.
    "464f90b55fb5d5ead10c7fc75f64315f59bf5adb582dc43529796ffa5a323a12": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="9aa103daad42bd39d51e4344fc770e808f7ed90e6257d853c156d8d63d36dc9d",
    ),
    # 008G0104, 2024-10-11 to 2025-02-25.
    "4d002d4ebe5a75bbfc0db76ca5f806830587308d2a1c2e3803a70be3da680227": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="17f4a6d7246781f77386c5459e248883693b368d9d7f5725f02ea0fbb7558815",
    ),
    "175352146e6c5dfdf270bef4b964134585a9451187d8471925dce01b00128bad": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="836f82bb38afe38da73575600e1b9cc16f5cd19ab39269f074a9a81a42b63078",
    ),
    "e3fc76299dbe1613a4ae60be3408c764f5ed792c4dd3371c8a387a313abb507b": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="8cb88dc226f99ad40e0c1659595d1767f0069f38edcc6122a2cc15ca14fc3b5b",
    ),
    # 010G0170, 2010-12-18 to 2020-07-17.
    "e1be51d93a202e3cbd221cdfb5484f7f8b14add0f93aab2cf3895d0df02738a8": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="1418f9d9379b976ee770457c3e8616ab435f2dd543fddffd65b06e94a715ea11",
    ),
    "4f0f79fce06e719d51b69b75cb896986840052fa20b980660f5f8923f04e8aa7": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="db7e730823901e888dfc7615b963595e7fd667b655cb79e8a910149f399bb114",
    ),
    "fd47503bda8f91cea3c1aa10e02270d1c8499c34414a324dfefb4bcc5d679457": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="478fe68f62e6d3416457102f471eeeb7f5c196e31c13824005a1524bb7761cf1",
    ),
    "2df1d8bb1778df3c2bce5fb3480747ffc57a94ffff33c2689b578215408a6044": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="ca19434714c5c80f325fba4032a7a64383403e3ca04fb88b344f40821de8a4fa",
    ),
    "3f694b2c7f96816d910dca58fedaddea744c92822e69e960137734b0bcc90972": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="52176aba19fd24bf16f9391c7f6f782fd24290203a3b0516b3ce8180d84d4b0a",
    ),
    "b64728bcdc0985c444a23fd382aaf36d56dbe1ee0627f6d21738e625bb5ffd32": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="83e3374661bddc2092046538021a20bf20ccdfff07261673020fd427048caa54",
    ),
    "01f6cac2749c1acd50b4ca6f8e2d86208970e5699b49ba2b3ef4c802306ee9a4": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="09da7644ee15eb4b4834d9ca12867a297c4b9f7b79dac1e7beda67f0b9e5554d",
    ),
    "3f6a0d8be9e95f4b2fceef6744b64a08179f8d541c96c1479e934bee615039c9": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="94fcf452e45be3332aa5eb993c2942de3200e3b27e6f8bb4be6f8176b3108ce4",
    ),
    "4fac2679a98de2586927c2b9c20975916bb66d0224bd5f50737fd61c61917d31": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="e3c0a43970b2ff5ac47f9e67cb33060f381efd16037bce6a343ce61b0f441ed8",
    ),
    "d51af2e11cb927af5546ae7603717bbeb2a3f3f94b7b5ab19c978f2b678e26d2": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="d4fb8511256f36aa39eb6d44482f729abf35e7ce2e8306aff1d39238d0359253",
    ),
    "6e6d14ec24be8f4cc575869fbd34286aa81e1c47926ae33d2d6c494eb7a1ced6": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="47e82cd0fa3252afefb989f3b7f1e26bca3af3da1fde41ebc417e478ef19d6fd",
    ),
    "1f27bd946d5b9523f1844c1b24a3009123cb0f74beb719cb79ffb0d7ef36bb8c": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="d567d23d89be94c5d5f2749207b404ad071e2df154f033ea713562d278c95006",
    ),
    "a026604a384cd821bc000cc28a9f7c281d85b739d98a4652518578115039e55e": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="599425cf9b1fbe4d0e96ad8a2ace79320e2928d57deee2be472fada04740608e",
    ),
    "2a3871863978e328894b8bda1b45cbd5b635f9af7b8adb61839a8e9bbd2940de": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="4e42fa3ab4f847bdc51168292b4cf40e189dd0dc79ca6eb26d47e47fde30c74b",
    ),
    "a5b059475a5afea4cf512fcb2e48c5b942b025066ebc2486992bde354cabf13f": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="edd749c8b8f0f16ca216df3ffb0b1fdc46f0210b4686b2552f82de11b6a90e1d",
    ),
    "fec4c650086576b065fa46e8049acbd88f868c94cdf0f260a3e8d8aa6e5be113": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="2a5bac7ce06de585a9d2ed763049e54d09c6fa12853eaaf141b4c74285db3126",
    ),
    # 011G0160, 2024-10-18 to 2025-02-25.
    "76e578b617297273e22719c14035e49efb4db5ae209946000ae6288cccf3dd9e": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="46426177c467a5672730ee5d04577c5d5d6fdcdf81dd02062eb951b0ad18c278",
    ),
    "ff5c9c9c96efa5b4624bc26827b968227173c2a4a2d1f7a324253847b883e13d": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="7b4e05ad0b83fe1f79097b304c1d0947137e52fd1bcb610491e92b160392b434",
    ),
    "c0aaaf1d6fbabf194a347fdabde8e458d5b8df97149c548fef285aa3fdb5394c": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="aba9314da7b8410b0a98f79ef85643f176ab7098147162aa35d1afdd389925dd",
    ),
    # 088G0492, 2021-10-19 to 2022-12-08.
    "c7ea7505aa27b0242c0a447b798aa4054466029088d8a64a8f3bd1f30744c895": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="35477c9fcba9a8c290134102d30142cd942f2d49a69624349b57ac547ef5b5f7",
    ),
    "58eff9e6b559d1f40192c12da06cdff6004a123b30047f151186560ee3b1fb5c": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="318465f6123215b26f23f5079674ed0e4ec148aa019d4c3da3b3e977bce20369",
    ),
    "c3a06d1239ef4d3d6dda292e76788e6979211b45ff416c765642f5bf053fdf2b": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="e5bb0119a814adde170b0c8f6b2553b92726a3d565f4473bf6071fda067b9972",
    ),
    "b766f673f868b5e96cd64e6f1a39ac994339c894ba9b5edd14bfffb90402a0b6": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="0753dc4e7369feab2d3ad9e311d91f276364c63a8b218d5543635d45ea0a58b2",
    ),
    "62df7e627dc69c3bc0b04425439908496e75aefdb0238f8cf93582e026c3e44f": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="5815365eac6f377d66e755f5990d445188e7a5f73a15a4a76ac639c030bcde25",
    ),
    "2c4ad4df4b81f7cf99bf0a9013d591db9d27697be2299d344a0c0252c103a63e": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="24d0404e093f7632a09d0c0ff603d306b96cf8b53d823d7e3ce1b52c580aba2d",
    ),
    "ef463f8844a2e6cf5bc6cd54ce66a12b21ec2058272055804c8be9ab679e31a1": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="659f2af77c56f8bae3f27ffcfe8a0a86d30493286e8ef1c27213f9ebcabcc934",
    ),
    "96f271019cbe48b77e1222efef7e057d94686db87107e7b273f3f7c7b02b6eae": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="66b5d9a4e0c920d7b070519eb00c7e4ac5d4d774d36d23c1e2b75c9121dba5e3",
    ),
    "db0bc491e7997f584c55a6ed0776ed6d2e7d7a17a1f4b5b9c805abadaaa063c4": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="5f25802ba8c664120889c69d942032d75a5c2eb930b5ba324c465eb6221b4d69",
    ),
    "1cbb430e78f6e364c00717a701f4aa8bdcf4748aacd36077b96d8c15f8cd95a7": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="f3d2d55d9c8115dde8318d07125a2d4bb8bfc5f4cdd4c4c1958b4a71b3ba3eb5",
    ),
    "31d9d8405e5d434c6ccaecb2857cfd2cadd5c5f2fe39f428771e5daaefea29ac": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="54d027783b0a292c5484b22f7c2b974a8d598fea1da73813e724a89874a5e573",
    ),
    "a80f1e9d07443bfc56001c773143f1ba6537727e29c7ba025aa2c963259f2651": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="767521561240560037ef95beaef6351f96cf07a2c20a9ad38220d8b1b83dfbe4",
    ),
    "322a96ee300387b80625a051557c4d6d291f6d91a23a7d9a0c373a213787cf5f": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="c37b6e3b378b286c931e3a43f34984139d04a27340da8a6132043f9836f2d215",
    ),
    # 090G0384, 1998-01-01.
    "02f506d4491a4a1fde08b00968b594c3a6e79da1907fd0d73655501d97cc15d2": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="9d2349d5c207a6bda17cfeb89d0fc0c7c355c50bc85b950debbd1cc46bc8cb32",
    ),
    "44b7c14a37e0bcf9e34958ed3a70f92179923870d71f7794826d41454eb0373b": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="9d2349d5c207a6bda17cfeb89d0fc0c7c355c50bc85b950debbd1cc46bc8cb32",
    ),
    # 17G00129, 2022-01-01 to 2024-04-21.
    "49e50ff7686d3ede918f1c6ae10c50db429f8985ec2b5469b27d1b674bf96d96": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="79350d14d04ef8f24e31c828e9e9ccff07931e152c715941310df118a9e0e2bc",
    ),
    "4a8acf275c0132dd381a3ae8ce10e9c45daa41bd70f5b8b4a897b54fed46e5cb": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="978bc2b5ce8434a73f47b46f95cb19ae731a482107ea715fffb74406dbaf9967",
    ),
    "7259ffba38d420727e444814cc9b52ff1b285b1de8b0d173eeb833eed1c7a78a": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="5daeabe4afb996bca4d3145c958f012bc18547700e7898043c08c9eb79f9f10a",
    ),
    "365624fb37a75da69b940e9f1a6ddf5c784b085a019009799a71157a86e612a4": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="142696f30c276a1f817d1fb546e7900dc1c4abd0c2d6fce501604606e0c62d92",
    ),
    "de752e281bf618be4848df2f77d933a3391d590c72210081dfad1c012a530206": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="903f663f61f1c45e28f0266e2c96683659181dc6db28a75e4bdaf396f990a0a7",
    ),
    "444fa0554a02c61aa019fe71be8f51e3528f61a7183752e9fa2e7e56eacebbb6": OverlapException(
        _ARCHIVE_REVIEW_EXPIRY, _DIRECT_RENDITION,
        evidence_sha256="2c052daa01422f9ae2a3893153f2ec6947e596ec3d8a0b9dfdb40deba87719d0",
    ),
}

# These dated exports differ elsewhere. Every disputed section agrees with the
# selected archive, with the same ordered section anchors in both archives.
_DIRECT_SECTIONS = "L’export AKN alla data indicata conferma ciascuna sezione discordante."
OVERLAP_EXCEPTIONS.update({
    pin: OverlapException(_ARCHIVE_REVIEW_EXPIRY, _DIRECT_SECTIONS, evidence_sha256=evidence)
    for evidence, *pins in (
        # 002G0139.
        (
            "a0d6afa687efecfc01420ad1d2e1271b194b93867afad20f48bf4e1ee90f174c",
            "33dd5efc6415b723f3da9846dab5553ee066b451e81c2cece419fc05042cf3c6",
        ),
        (
            "db2c4edf8a7192548fde10133cc583393b9f17a74c1731354a77f0d0e61ff573",
            "fedeae21b03f95f51bd4e691c405728aee1674868bf565198ff8692f1e1c6bdb",
        ),
        (
            "66b91ba5ebfdcdcfc18e7eb050f7684d8cbfca189ca3367424dc107641adc9d8",
            "f8d741e246db24855b22b4715b2fa46d6bd8e2871f19ae9193bd9b1e0d43064c",
        ),
        (
            "2f5d1501ea8e36b51d1034d1bd082fe34f3b8485697a6f637749330fa49ea049",
            "7e8a5b38f39f86e93bc1a3fd2bd5077cb62b35eace8090acf18c459787e95096",
        ),
        (
            "ecaabeaf8a681eeae4c30809a65181ef1e21584ab37f2ebc6242fcf79303bb70",
            "db8d74e89daaeb7018aabccbc4501680ca1b685c0d9107c6b32ca0fc2f588f3d",
        ),
        (
            "373920542895ce8596935461ad3b1f8859236faec4d78e8421017bb3cadcaf22",
            "537ae87c8f7499aeeab486d8a87315c08c8d9b08e0331fef836e08763cb59dd3",
        ),
        (
            "d7a0d69240a5594b52233936c897d5681c68e77235c35a613ce7df6f9ebd1913",
            "13442d69964e34ef928d0359484be4af0327dff5d367b4ce8de14e14892363ac",
        ),
        (
            "fb8659853867a68dee93679a7f367d8582634288593ba85219f978d68c767280",
            "2b47fe2bb59786d7784ec47898259ed6cd0ccad36daf0c9f9b8973cf78bbe417",
        ),
        (
            "03cbbbcfdafa68aa2e2bfe803abce29d775e0ac14e7bb18056d54229eaf6a6d2",
            "c61d94670c406853d7549cf3576da4bd66884a67300a40416155cc085b6e39c1",
        ),
        # 006G0171.
        (
            "58768c65419605f70743341cabccfcfc4c73315a5408f042acaa9f53871d1c61",
            "903b720646e7deb0bb03aea2bb246e97f9b4b641245710c7a365451aebb3b1cf",
            "fe0d3a052ca82edae291e169235c7a22b154c4687adce13e52eaaef9771f3d95",
        ),
        (
            "62c28b10e7bef9cffb46ef572d3dc70c6f614d64ffac307cc65c2b00e6debfb6",
            "060984491246c3b814eb9679a3016600b2c9d283e8181c0b9a5ad35dbb0deb47",
            "5f4a6a21508451fddd16dbe66610798a3dcce693690b6cd5dce247f0d379f038",
        ),
        (
            "3e21ea4e23e3db5599abe415d0330d05d10ecab5b2562c7b5760fac9e55e94ce",
            "4c8a531d17e50e39a5ddbdc4924ed0b814940b6ee1bada82f44f57f0a8f2517f",
            "d392b7f21ff780345a875673fd5418ac7f4345c331c5a7e09e6eae9b9157bac7",
        ),
        (
            "cddc571b5590244e281c10ae2deebdd5bf36ac5ba1d0f9ffba10b17b3736de6c",
            "20bf606b01415bfb4067beea8ba12ef6d80ad84bb084d52157dd28c2da8139ec",
            "73248e2e1b5668a2283be0a51b33ab2b9254118f74c2fb0c1af5b73123f582d5",
        ),
        (
            "1154b9cf8886e6aa4d71eced019596e12db9602a6a642d939f5e88830ed5c143",
            "2753a992ba41dc11de815b5084527e21ae1f9407075bcbee1bd857a1d5e30066",
            "a63347228b30451458e07be1a364baa228f34fe4701f632ea537040c02424f06",
        ),
        (
            "0eeb0f31160f3ae608227ffcff3c901f75f8a8f2d30bf0c5255c931695fcb14e",
            "240fe82bcacbde13d7b1f3d877384cc05ad4381c23c9e7dcded0eefeeecd8c04",
            "3b6ea01c30383ea358aba965e5b04a092bd8060740fe1fb3deb51ec1f831c96b",
        ),
        (
            "59cb7b65fbded003fd61e2765c0c398bf4aadbf9e26449f476a5d06b0318300f",
            "8f416514e5edba0de27c9d76cf5726cb9990b4b2465b28dcaed942aaed7b5e13",
            "e5d6e8a00eecd7a6d686a8ee976b3743d2b66b6f4c1a62e6d035dfcca4f64bd9",
        ),
        (
            "ce43b9d33aad72d3fcb688677256ab6e2ed046dcd1b0f04451d988f7b77a5d49",
            "75b6f1d51d6ab2c67092c7674de53dae9ace89252eb021c2e53692b46cf40762",
            "b6f830c37e49feef6c5722daa51fbc51d36f8da415f454d47e7496bbce202c34",
        ),
        (
            "2c491e92169242806563797aa2d39dced1b5824efbfae09a628043dbb727c12e",
            "33c2a2afe0e8f22f097e8c224c613e660037248a66de5159694bfa45df890f4e",
            "efa40075ce86cbe4b791f0fbc33ca26e6dc90e64703c6cdb34851af5b55b4503",
        ),
        (
            "7d24101c352da94b0503dec324e47dbf6ad2d2efedcf81b45b3be043ac3e3e8f",
            "955d49749378fff2c0f9aad85c0247224a6d2670a3b81b74aafd5a4f7b98a611",
            "9bad8645cb25c3e80d69ecae7e2237410b91645c1de844883211fdf79f4034fd",
        ),
        (
            "155136fa6b1923dbc6d9935bb443fdfc4de0642febabfeca0debad945b9f13ef",
            "344f9871a614ea2714ed3a9a97af4a97673b264f1dbf703841e00dc85d856bc3",
            "fa66c41fe421077dcbdadfe46056245bb9a318261e25e14fd0977fdc604d1537",
        ),
        (
            "8520017e622f202a1064c89ee94297e40aede916686b22f624d0727103a1bd4e",
            "2ca5ad8006088215e54137c4a0f15a8bdedecb954b9c87e193ad68dd64658122",
            "6af5dcaccc5dd8fdbec1e7a0214c2f95c2dbe532ee6256083a8655562b7ad391",
        ),
        (
            "841dd6c9bde1114c5a34acca31143932559f60148cf86c490a15478267a5b1f5",
            "d80b1c60e2be284fe28e2b90b8611d589aa39c7bfaf80b027a480d1b2500e927",
            "ed5820c8dfa5ea2bbe353dee11b0c5e0d099c907cb9a5dafd7f6aa01248e291d",
        ),
        (
            "dfc991572c33a94673e3428ef4568701c09cc45b5052e4d68d3100fcbc3d2473",
            "6737c189f25f945628502a280501ed39a6a175ec678014f3e3d7b3861e4739a7",
            "c8cf330152c7c9aaf95f16d9b5616a790f258fb7960336e3ba8094d91134fff0",
        ),
        (
            "5a630868ce2dd6b7d9039a6dc18adfea8f30232b771f9c48d6d976392bb30fdd",
            "47e275abf599b574a8b2ba0290a2445d0575a5ff9b997e13adc8c82d226c5b4d",
            "b53d551e3e0f4fe8031e6cf861623f2eb878eca1ecda87b7228b6d3c7720941e",
        ),
        (
            "7bc3aa5b2d5448cc4d3b47d90d19ed3fa5f0f2f6a298bae2c65d2b6ba596c3e0",
            "546cb846f60629cc92bca55f6b18c6320dd87dbb1c6f66e9cfa2b43ad0a549fc",
            "d16b5bfe3326d0ec86f6c8423c1e3de7f6e3f3b29d112d939cdc06343e6dce86",
        ),
        (
            "05e1ef95927d9587417cdd4d005bd5fcb7a7649d673f46bbc2bdad8bbea4f5ab",
            "4031780a52c86c2d3e78ff3e1e794cf7bd856ef1022f2fe9445f296dafb4ec64",
            "fb93837e2649534d17f46b533d960b0112872ccb501463f3bbb4a3a974ac71db",
        ),
        (
            "ffd94bb557120952cb56b7fd015252bd1e8b4cfc4e50db224e713de8f630550e",
            "1fe0c9d23e3fd65ded204aea89f713198f8c22b670966637c07dae899203b4ae",
            "9e139329287dec7712c054f4a50ca3c4dae1be9a8c368e7cabae1357f904d289",
        ),
        (
            "486d08d09fa2a1925549eb46c18877baccfe99cd9da88295ec9ba653a6ddab40",
            "974244b72c4466226e255bcfc390fa3e39cf7908d5bc832655558fb068e37d38",
            "bb15f7d867e2fc1ec0439bc7fd2cab7579a20d2670be068612c0ff334ace0fde",
        ),
        (
            "c4b14ddd5c228bd19cec7dc84f3871d0f25c4f1e8a4c240cc1abd7aca5611864",
            "ea098aecd5971ec6b3f45ed3b6d5b4935bf5cb55f519db8c79931f513fa0f41e",
            "f9a674abdbdd40dab0697755beb8315bd1653ac5e15d8543e429e581a90b0473",
        ),
        (
            "bfacd51b68db370de84c21265d5ff02991f17eee3c228ee8996289a9cff834ee",
            "4f9ddcf768940ef1df1735f367a6a0a5e0c622554c4abf8359394693db530565",
            "bffc23a4d9d35ddc792e95a2ccaf192fc4ae2c85afbc7650d14583b86a73aed1",
        ),
        (
            "69c502976397c8fcafa492b8ddb87ee2ed770ab722c74dc02dbbd965798e20a8",
            "6db7cc7d8e0954e9cff1b9582249070afc171267756430936bb5fd9a77fdcb70",
            "92d85fa710b195b370e1fc65f950f4f4a45f9968a929c89608f9507386249b71",
        ),
        (
            "25ef65434662097f5170a3b8b8147208a390a92e7afac570ec53a178f049a212",
            "63f1eaf0ea1b8e6b845155a77600cc938c167b710ad060460d6b08a364460b3a",
            "7f7e193a7e2ed4928ba453327c9e7c37b232f109eef51d9e0843f1cf9061c36d",
        ),
        (
            "f03a5bb7decfd8c3b20abb025c16d151c2a843b5f8a146dcafb518cce71d4eb3",
            "785a6610967ee59955ad9f80e04f55a980753890cc38bb1ddb8122224a162133",
            "f0723db1573a10c1db0f8dc5d5e581b0126055445ee49079fc9d2104e04a114e",
        ),
        (
            "ef26f583f9a51ff9fb0c6a7aa922dcfd2f88d64a8bc141d2e743df64d04c80f7",
            "ce1eaf70e9f6773c3eeb019cfc8a52893d4b7641fc371ed0fe29651163775aab",
            "d335a6146d81987da2a065d55f61948ba44bc8dc4154e4fc3774e13e019dde38",
        ),
        (
            "9da24d6a278323c2cdd43068c0ab636c0995991520c42b3f8681915ef0eb1b08",
            "e2a7f2f30a23b2e20cf56160a61c14b432a9b5e2931ba7073480510de82bd4a8",
            "e9e55f09c83341af25ab1f8aaa3a55fff3a26b896f95bacb0e424d6dd13b6079",
        ),
        (
            "799484cb3524a614a623ecd13b5127869eb5127d413b647c5b4d969984d46f5d",
            "6893437c21f3d64e6f8994c003de23a9628b266b83a09c02e1c177af0028396f",
            "d4f56754552723fe5fdca462b49bbbdd5c592b74b8d29e14e56a2bfdd07eae48",
        ),
        (
            "3f3769c086f724799ebad2c3cf90626159da4b364a7b1ef3c5d24eb581f48b14",
            "311af3fe56e9f98e194aa065af9aca3c1368b57adfbcf11918d894bb8a81587a",
            "ebfb7eeff93def12dc53f1d8630237762cc5adc3b9aaaa5fa500b74d0f92c233",
        ),
        (
            "607b3c717318327c5a29ba0ace4dbf3c8c686bcc342a4dfd0a143268ef9e9241",
            "280ff07c467af90d50111b6e8353321a9a2f40f642fb369f7ca97c053aa4472c",
            "48fe14e61fe5dad1bd8941e24fdaeee29f3a1faae7b0c62afb9398540185a023",
        ),
        (
            "3302b4db2400a7627bd0f56886d1d280c011d21c25443286ca90fd34a933980d",
            "acec325b7b33c1b12fe3c9bb10ca68634cdd2b7fe8019a34529cc4a001c0878f",
            "e010c11a0b26aaf525845d909be2fc95a307e9cfe553cc8899473ef8f7fba7e8",
        ),
        (
            "0663596e95c35412ba410a011f2559e871164b39c28e450e052a0908d437faea",
            "7d322ed61e39e7a87b4d7437b2a8fe4914cff4324bdc3735243d07afe628d29c",
            "dae0dc94260aee70730c6e279ff21cb29846644660feab3cf1da84da4fcd40c7",
        ),
        (
            "4458076cab4a329a991ce365a7302dc79634f61c3ac623adaa792df0191c765a",
            "6d7238396682276fe46db45781c42ca0c5149359fc4223731a5f2f19c845237b",
            "e0af9b01dac3681cfe9bd425c612cb92eccde5640ff3f67bfdc63100e73a3af5",
        ),
        (
            "1b3cf651c7a7d65d260cc63aa0354764b1f6a3320e3568ec83cbd2bcfc528923",
            "994c928c4d9191c87ac8b149d29f43647038c5417b815f4af598dce118e295e1",
            "9978dd8d93c08b29a6508eb40179ed9a59dd26b1211e24e1b17248e1e62ff352",
        ),
        (
            "e418cdb2b981b1961d5c9d2e777424730e1ccde712fb7dae39ab6356dfbece1a",
            "bc42d3a1f56f3e00572d4562a007df094f2b4c056b097e792512ecde6b53e1ed",
            "c324e45468a159c1816ae7639bc57a3b0a35596d92f8348aa475c480b17be41c",
        ),
        (
            "78e046f01bac51c38f1fbff6bd756300c6351c6552adc798a51599bca13b9cff",
            "581128468d8d8f2b58ae14bcdaf3be46433656654fdf27bdd114928ea3f15d5f",
            "bfa5c006729e22f281d30b3fbfb497c01fdd847448586bbd01fc3af9d8b69de3",
        ),
        (
            "8f78d092abc0b46d97b0da5e73e42ff6d71b0ae931aef29211e9b05a7fceafa6",
            "66681660f026a97bc83d3538fc6b7b638a9f4167cbb0b8f38291a47624490831",
            "b817a85480fc8b46c17b37689067119c3fd0c62d0adef5e67acc4d8fe7a89607",
        ),
        (
            "0bc156f206bbf85c235c7cbb69149efa098ebf0e70595d061c3aa357a6a4303e",
            "317788179e4e4456b83d106b7596f7d9ff8d295bae02f54a1b2cbb2818dbbbba",
            "b06d980c1fcc7fc851855a792dd0d61b2d3ea3f77b24ff9b3684bc33e3e71d19",
        ),
        (
            "a179baff6d1ed0f54bc1fe8e98a6b78513fa2a824734e37c95dbe2764fb519cf",
            "68f57590e8d24f7a073f8036d2cc8f88e4316013ff1303c870ca775060a20f50",
            "d19115facfebc606222e452c1ed9810df913d1e7a099ed9ab0ecbcc4fd16f7b4",
        ),
        (
            "d2e4b12812baa91f41fc3f9c6c2d3bb544652a103d2c78e2ead270d7319cfcd7",
            "58225f5a5ddf980bf5ce36e05a601f7901cca43f638e3c6b9202e306a02f3044",
            "9859806ced076ed57ad670feed62addf0a9ec0713ee5f105ddf9c1883ddd6716",
        ),
        (
            "9a556704d1b5219fe0ecc86af070ebfc4e9b27098a2fc24f87b611373067709a",
            "2a31bae1f1b4494fbd0dc3f104f4a0bab3d9dfe2177c181761fb1890f2291c37",
            "5f0f058cc819f9c6d668a16b377e2b403c9712b625fcd8584afa0bf7d4cc20b9",
        ),
        (
            "22cb4203819877f685be11579fbd79c365faf76eade665eb26812d2cb17637af",
            "7691e0a916ca58d2d170ef699e1a0c6a4cacff856864d9f645bb9d2df34d545e",
            "f0a5b83d701f73532930a9d3dc3ca3076aafc7332ab038a2f53ab3912e42e934",
        ),
        (
            "b6c096d55050710a6d3caa042c6ea87faa1576e85d39207f67a9377fc3d4021f",
            "4bdfadfe8f07f15dec67841e0ccfbc590b32c23ec1c149e06adbb0822bc72161",
            "9852dd65223c3862950b7f94122ecedb6075d6592877520c90e6b9239008ed77",
        ),
        (
            "6853d260b9fdecf9c3b6e32607a791676da7808447e25b45754071e1c6cb3472",
            "3ec14e069b9c41bab9f290f5207ec61b73a62884489a5066efd25849a1aa0aae",
            "62961dce6743fde5774e940eb8dbfd7ce3777a40b826d4412b233b52817d94ff",
        ),
        (
            "cfce7d92aba63715f0bc5ef4838dfc98683e4184320f166549cff82d22859a6b",
            "21109daaf058006681c54a0cdff0a1179c002f3723f85e718e93e257a0d98917",
            "3f72cdd90b7f75365672dc4edba8b74efcdc86f4cb0bc58d2702bc0e7a98b52e",
        ),
        (
            "6d762f43168ed0456c8c103c2340a2363e62cfb57e1db24e37060322a15cccd6",
            "92d173eed62ab85fd0c798704feec7a6328993f1dd40e76e8f6c8cc886352775",
            "b55eec45dbcbcd4d4037089badd0c07704100b406d5d3b48a66ad399726442ec",
        ),
        (
            "9d1b97a4cf5163eada9c1948250bdbbf913774f0619fa61b6867cc9f2d1da1df",
            "62d198d7e0910e8393102df903e9a2a3a5f91ca1a02b2c45039df80f4095f349",
            "b49b8f1d5ed2c435307cbbc6d0e2bf8bf1778264ff9caa725347142908dcb145",
        ),
        (
            "a88cb19ba5e0bd6b8e8dd654466929fd013ad6d8b9e9a4f03171210558cac4ca",
            "3db6e7c07cb03e6561a154eef0ca22f351e2042e122417114f36b9b5c2df511d",
            "c2edd5f9f05df2512060791bbc253ef8bb51ceeb7fe9eb7e1758d4aa35bb1067",
        ),
        (
            "02ded768361cb35c3d396450807018c8586f6e19302a8592f931ace80760afae",
            "072082ecc80a2f658151dd9814a220415f0e01241a07076f7b31c1634f23bee1",
            "4d76780cfeddde5baa3ff32b2d45aa4cb4bdc8960e7345648f20ef9e28f582ba",
        ),
        (
            "bdad59f426bec8b1d0ad059e7dc36cc98d7814f712216bd0063372ae7e4e63ca",
            "90cfa5040b7d9c0f3c36bbadc375826e50e943cb48e1af5dc8d3450b226ea583",
            "bd9c061991313494402a713897302e9f30bcae94c2a18e1ba3f1f2dda7381208",
        ),
        (
            "cb7f44b6271ca10d7c2ff7f2b75fcb47e4fac85970af1fcbdb9f806ca741042d",
            "54d97280047b2d10da4b9ad42bb6444a274b8df00cf3683bc5635c7715247cb1",
            "7c59a979cf5d26cea504f9e1f1ceda2536d325e0ceb963a788116a66138ba3d9",
        ),
        (
            "c9adc6c2059936698c69b2bc5090c43e8c3db14dc32adecd43ef539768a1c6b3",
            "76ee042aa6e6a0d7aa820db0098d08ad248f9ae1ca9b6203a48883b481cb9a73",
            "e0445dfb0a8e1a6bb04cda43218a30a7152407d8dcf53ec47f4ac7db09ba2b0a",
        ),
        (
            "5ddf9d6184770f965d3677107723efeeecc4aa2e73380bd48d8dc90f5083ac9d",
            "1e92236efdae299698a3ae0a387486fba9a9ce134fe1f41637bd461addd45f55",
            "5bdcf7d1fe871ffa7efa6c11a93cfd6fc4ee00d690571f2d83418645955c58fa",
        ),
        (
            "4c872d39371b08936aaf54c05ec160b3ff90d4788bf9a970e7c84139f17146a5",
            "98cfb0359b536b1ea65ef6bf4fcb3cbe9a6515b16b895bbcf6cdec7e94f6dfb8",
            "ecb4e8362b28db799aca9a05fae1e776adba21529f66a3909d8a6b79a7de663a",
        ),
        (
            "ec568a7ee32c31479bae9dbc23b5649f5bcfd9348c10f7ec291284dec5c0c68c",
            "1a1b0c14975e6f022618cd56885cc9588c6c87a65d9f22199a30a069b1dacf78",
            "7e6a2689ac7615c0e66eb9bd57b034eced92253c8b8ba4a2f278d69071553a3b",
        ),
        (
            "b7260b6cce2eb7e7c1fde108ae09021d645ac8b6fe8e9d9ea171c80e812fb891",
            "348961811f8b3b332e1ade4ead394acf72ab8c676afb02d4fb6b8dbb88b25c4f",
            "ac88128560fec087d208d6da0b1598d546563ce132e68190150d582dbef88723",
        ),
        (
            "41ea963f447b4eb495bddaf9b10f94fb903e147c3c637d8a9728f5c13a810361",
            "a1c0de7f266daca769c68b2c3d163dcab520b19b971ca5671081c6702db97c44",
            "e83ab28f762fdac5fd0f8910b99893ca2129cb53720da217215ba5f6b4437fd2",
        ),
        (
            "d0ad9314f8fab4007a293bb1a8c29de0e8170a82c161daadc1e1d9ef2598e244",
            "2138359a0130d49ffadae9054a52165fc4e5355591d928d4308a0a1acbed8b29",
            "76fdbef6fb65d97610196648db06ab241d8f5cf884c09680e1f53f97b1d40724",
        ),
        (
            "129f776d4ed80653f24691ef5f2e72f1bfdb5648fa76e635c4d32ea5c685478e",
            "2608214795de21752dc19a1722ba60708d59d32b5b62d17074581c5dc99c0e54",
            "eb0956347ec3ac599a27b9f4237d7121bdd708d52026ca2d7651b1dca85875d9",
        ),
        (
            "970c8f6ce057dad40f375e3889d5e97afda840a5f99ba8e10363f76963274a2d",
            "0e8d49e0af1b3f29f13f6771ec4f727c86eb2acc04af6446efc0024d371be4f2",
            "3fcfb7fae1a740731f9868fa209ff6b051d2ede25e352bc2411e5c2d276bbb47",
        ),
        (
            "cb214f2d0567497205553349ac9f6d21e0fda262090e20817a212d95b125e233",
            "15b3f213b32f920aedcb35bbfe2bd387b10a4588c55afb3a1628c308635ca0dd",
            "64688bbb34b363aa93b20ea71efd55c264770e17d3e132638080a1f67f48dd4d",
        ),
        (
            "155dbce26aa6d6940c5215a947f4e50254e017413cf18f8f2bf594d126a8dde6",
            "3053349ff95e3464adb3ac3967c3093f65186a7eb61d788ab611c2a21f406a37",
            "faa8d5ebc05be1c6125e746368bd0d7a28d52566eef73ab14532f34f3ced5788",
        ),
        (
            "9352eb9618dc98195c27497fddb910d8dd100e6f906a8b4167a83f8b47c5bed2",
            "08b5767eb8c1a2c160dcda6d35b07183d63a6ca519c605b4824a2697de94a485",
            "d45efbd2ac844f6eb9880d445492ed1f662fe19036100d09413e982576f6b3ed",
        ),
        (
            "13fb042f286f5a8ddccc08f50fce9175d8d3c3370eda6bdfc2eed1584af78ac4",
            "a7150da846e1244a388d982c2a506e9c2b96b4380846d21d43a6c3e1acee1aab",
            "c3b4434e886ccc5191e1a8ed807391765c97be4818cca57d257841d8ce87f31c",
        ),
        (
            "c63dfb64953f82c7992080551c215a6543c9076abb3fc252ec3060c7c54dd770",
            "60a4f69d1ab2130de5f84cbcecc5fc24381eea08ef0ffb555137e29415f232c7",
            "6a1d14b4717daa710311682ff4c010fc89ff59fcd00dbee6237083669837fdbc",
        ),
        (
            "60fde05650135fcb811683adbac12cdb4f9e55db503dc3377bed9db28941a82a",
            "4a02a8eee4a8836cd6764534980c6b7e9dfb3a386f90f1fdca0093b7a98bd1f2",
            "c9f8518ef055f29114321fd7e40e2e6a4303c289116b97462b3a98ff9065c555",
        ),
        (
            "89635d96db0702ce1eb9fa6e27edbf42a53f6988aa83c8bd2abf41d12077c082",
            "a9cf0871d5afe01f5d40bf52f4011b2d151b38d91666095ccfb891fe45f04cd2",
            "d7e4ce41a6fbc8c25f5f784230d9f6c4e7435d4a104cebc2e87ece774d43d4ec",
        ),
        (
            "843096fce794f6f48c83c913b2de92c463e0d4ec1d37f7968e49801be1113915",
            "1894a715ab24eba88bcea3f673a303aec16e7b19ac2136b153e32bd0c8b6c8e2",
            "80bb3a040ba902c8e6e44368c491c5b78980e95addec07ba8f7cc6fecd3e1b68",
        ),
        (
            "08c250b650e11572c07f847a2af766412bd08e5836cd3fb8f0cc715e8e7fc19d",
            "9e9ca4ca70c364fea03595d26945ae3f86811bbd6d58efd392b9c8c23f839971",
            "e975f28bd9bc0f25cdedbf1dedcd8317c8bc8065cf1730203cfa9f6eb8f9e2ca",
        ),
        (
            "d50b82856b8d4a153b89fca090581913db87e42f6db49a6a0d5766b29a9a74c1",
            "a68ecd90b3e11f4aeafedcb77a961ff4762a2b4bdc1c1a836ad385d4b79fec95",
            "ccb9e7c138af728791b209bdd2e71d056ed450236f3e6a06b6ce9dfa1fcc5e30",
        ),
        (
            "2520c36d451ab0c0bf22c93488ab84c4bdb13b437c727bef9c71fe8277fc445c",
            "410992efc47bfc4eac4df025ea5a4e22fda51b191b498ed1a7289cb133f333fd",
            "c9041de30f1ea2f129980142c37d230cb7c89ea304efd68e7630842aeffa375c",
        ),
        (
            "96d261e7c08c754ebdee6f837c25ad87d3587d9a68c7fabc87244e047b455b19",
            "6eaf4de358d32d49614685d39ad5201f79f8c12e46f40d1318ab19397414f2e3",
            "c8aa6ada4f420c80d7c294be4a5a24893e0def9a3185de3e3342103e4c0e8972",
        ),
        (
            "de465934e02a0cce45a85d4edf3526eaa5b519832bce048f705f9e1b8089a27e",
            "480657b5ebda32c21c2eee7d66302991a90c917e921d26640ca70e8040a2ceed",
            "ed58ac7c249e2a3f8e031a185964c7d561f5cfc17ae600b9fc9af65b510ec417",
        ),
        (
            "f54629e0b5e4dd74c0649d7af20c10783ab67c7eecf2551596c4386a36a3ae29",
            "45d83dcf09e948bf6a4f7a71eec8a79963e9afaff116a0a0125d044a6ff422dc",
            "de9184fbb509711b2cacf39d3b64a3ed18415fce54d807f4773e53e22f92a347",
        ),
        (
            "9cde005468df6ebdde811c25d8081531b287736ef2ddd42a5556e03cbfe7d5f3",
            "9d4ac383c2d00709fe9b4aa90e3db9a6cebcd38892dfe6fa5e641a9af080d196",
            "bfa2d131a44836a0568f3bac51ec1a46c5f67b4c38b860894988647d7d057e76",
        ),
        (
            "214d04991b49956371236e2a9b3c2998db9ed9f6c6d05ddd1f73e8fd8ae12bf0",
            "4146aa823fa1e6cca408f5eb5d5175edeb9d0e0c8d266df18bca2d4adf5a9ac0",
            "554574524e2a45a30798c1ff355367bdcbc55579572186b9c1817178bfd4e22f",
        ),
        (
            "385fbf5f66cad91a3f03ea72f28da0af6e5b8e5f72848e02e0bc15dd9308ded5",
            "25f35c8209d3ee69a9f535fff479ed2899a1dc616570091ea744de99207fc7a5",
            "e9faf7f726660a889ca72d524fa6d8f3dcc9c23f48d4ee1463f4858d3aa4bfa0",
        ),
        (
            "ca031ba63d210a7c0aa2f9a273482cdd27cb8ac94539473a74344c314880627a",
            "389766f969f27eb1fcbd47247c1d691a5941610511a19c0afc0d0e1299db6fe7",
            "7a94a5030a554f6f82d89f4e6f114b3d811a2e93d78fe2d887353e21309538b8",
        ),
        (
            "03578ad7419e79a2ed0bf287415fedb2990fd2e92024a7271d781c856590b8eb",
            "3cddd12580f22eb3ec00f52da0c28874067f0ccc7f1db9f26efc73e6d27558af",
            "7e9cda8e51e794597518d6ef4e75154fb3a089a56f2e5d1b75fd3537a5ca9182",
        ),
        (
            "df173f494a447a043302da77c41866fe8639724628f56281e9d2e7c4a15520f1",
            "163afaed511683db652ce984dc2f861947f6c8b1e5ee68e25666be3841c34635",
            "e4356bedcebab8ad11e65b789d032c7af2fe61c93429837ce60e0f2d785942b3",
        ),
        (
            "cfcbee69d0a1981aa9f8ace426d507026287086ebf95d06dd92fb85a83701aef",
            "8869f3554be6f316ea364f7f621609c07b9391cbfd29eb29fe3394a0913244f9",
            "dc71b44df5f87098a4fafe6fb2d597cd49df8a7d0d5ebaf0b3a8c263c961d598",
        ),
        (
            "971059035b8521acca54d689a6b2b53f17a9a56e6778d0a214ef116c97ac3bd7",
            "25404cb22fbdd7f3b25d7655fbfe0f48401a2b3a836be3c546026224c2fba722",
            "c767fa6272c362246947869b998881585f8ff343821bb22a98a73c78885e5e3a",
        ),
        (
            "2eed04a3a987005b31bbb815665c26414e7fc4922687f53336abf945739df3a1",
            "ed2ef558bb917e8df888d5c59d1555e8a3d85d4fce1b91be68220fa6bb7d68ca",
            "f9935797b15859b61da748b79b0f48180b2f976495c4b2ca52a4cdc1d02ceb6b",
        ),
        (
            "0eb699930d6739b800c482f599948bfdb716aad14242952f567f87e77488290a",
            "14e83f18baefa1034bb55755785a3b356d687efdd5d7853e94c91930d196cf70",
            "54b63f7dd53d53732396353e51de186efd6af905ca26d20903a01e77ab8682c0",
        ),
        (
            "adb8e578365d4f52dc84590e82b40ea72be5e976ba683250d657273b1c21db5a",
            "7a05ba0f1accfca003ff56e867c25dabade244b3c026c5f4d9bdcbb34961c436",
            "f876b420ba28110ea33ad1a5f832ad50d9ebbfe5b101682be7aa132fa7a88693",
        ),
        (
            "94b26663bdba92409c9f5a5b00a672bd974c3d7750911ef9da4278f63ea057a3",
            "4ca5f56935f4bd6c251b827e538f8cd6c6e21a6c1af89d0f7ac448fc58165dc0",
            "b25f44a4c9e0d80dcd9f6ee2db02d3ac234d49740de091e659fa7ce04aac35ef",
        ),
        (
            "d99297ee50b17094ec0440e325776a115360862e40994bad7b17076256c313d8",
            "14ed37932509e64470901dd26e72dbe500f947a7b7f6ac7aa94b332c641116dd",
            "57ceb901d4dea1757528bf5ef17cf8d2ed3ce4836711c55fee589184a7d9c6c9",
        ),
        (
            "22c467f58e30be6c2843bd7811a3e9a4cf502b630f8787e6bfbf513ca605682f",
            "1088b802a96b13324f1fd026edbbb2cae40a846f577bccbce070e8d41dd644d7",
            "1fa31ca3c1b810d7133a67ad54c66264bb7e647422e27bc55f3b55aa78734ab7",
        ),
        (
            "84b06c5f0e87df930964066e3bd91355367d3903eceabca1eb92b6c674f0f768",
            "33e901b04c580712e492aff530926725263ce5c52583df7afaa3d30724895379",
            "67b038c0b503605e0b05a0d5107be47cefdba65c6b7f6f5948ffec91b5bb74d9",
        ),
        (
            "038ae2313a020ed549dbd09eb621bb1a983610274c9f0dceab9c970804410db7",
            "a155b5cfc51c441855fa7c54d970cfea86490548838a88008e37df8b0b2df81f",
            "d4d641731e8b42d8ac5e2dcb53bb614f71986d45d9e3586236afdb11702da7a7",
        ),
        (
            "a8d92838c8b4150e2d68f8ca09d5efb94435d17925bace42da57aca41868044b",
            "226cf8ae44cce99669b8b143cefcf16134c0d0b1f99b9f91f3b468a9e06a0273",
            "fae89ae7ca223ace7edb91b4031330d18e70467191a09edaa7509399716bb022",
        ),
        (
            "72618f1101d424a1987b468134c19dc893a76ae0fda461c3bd9f91c9d2dff18d",
            "8d9ff4620e28df66871e1c7b834acd2d4e6366863306f34d2aa359c1fbcfefff",
            "934efd542fea30b2467d8c76238de650ee172715586d30871b8512f1997a5ebc",
        ),
        (
            "1a1b22950d9cbbfbc0f4df6bdf90ed7ea0c389b6f1a240434596e1c135c4a5fa",
            "11305752d09b0031e8c2a28014cd75015f3a373472021e5fe8b1921f2ac4cd93",
            "ffc486e9fe42b29b46d1119d2532b9755f9ad6bdc2d3f12f1cacfa1cc4dd9c13",
        ),
        (
            "a39189d51b43321b25b52f891a9e794961f7af393850fcec75c8e46b31792bac",
            "2c9fe68c1c27e2545e848d637f5252f32580d015b7994ae01b67e8c28b08b6ab",
            "b9e7a0ba40e21764103b5a07c3675860e76ddb333a475acdaa604dba2ab21e66",
        ),
        (
            "9728e77d46ca415cfbd42f0a6e355edcefb9dfa012d054e5c760e5cdaaf02f33",
            "4ddfd73a474bb13a2e374638b555dfe1e01b4d220dfc8abdb420e2c951d16442",
            "bf9fe838cbb7361fe38eff29bfe71651ccca4bb7847970df3b9667fc82a4cf1c",
        ),
        (
            "baa61c4d1cfc3b1ccff563f160aa593327ed3dc21268867e02b320823dd3fa5f",
            "389b339231afbdf256a42511b1de0f25f471558aa9fd96779faa1b54adc57bc9",
            "8572f9c87831c845001b48620e73f6b6f95afdd5bd8b0877b59562da3ef1563c",
        ),
        (
            "f69867a4047a2ea3fa941e21a1c31c3d68941a8ffe8c5c7afaccf68fc793d515",
            "02cf942321bb56794e0f220dabd5e74ec9a631a6157ffa00a21d85dccf8922a6",
            "85c850f9d2ba510ffde8b9a24a429231ccf970c06421a92d134bb4a807c2a743",
        ),
        (
            "1d7a077f4da65634a5743784d33bca279ae31e5336f003b6857510780daf5b2b",
            "2adc85f4ce0a2c21bdff5c430178fb40fc06444d803580eb9279ab615ffec7df",
            "a464571c7e4b06e183700a5a4a190491b92d66e333117ba67a06a5601b10b565",
        ),
        (
            "36be02514f1a6306aa289e929fb26474bca1f60671da96c24a3a122252881d1b",
            "20c7561e22c967e5b23f95788fe1b98c215935afe5e1b1fe5724da98be500984",
            "f6d1ad0906c1438bb38f8f07915e8e05a8fb91736a8dd7e0198bf579b8d5d83b",
        ),
        (
            "8ea410f1a4dace3533463ba4c9cae5df0f971d1fffb23b7b6a8f4ae5f5559b53",
            "3f91748a250dfb449fc7309916ebcb7da1f36801d56cbcc6cc040d528d0972ad",
            "83841f5889ee71a7ad2c35863179bd06f7f354b3038e98e84ff4cbd77350d8c1",
        ),
        (
            "dd15028ca95a5871152318e0a37d520d43592369db8dc131ff8006cbb8528c05",
            "21321d14c936c5728e9eddd8d697e8e0c6a824a16e94cb2bd13f634a1eb7cc0a",
            "2df08935ccd06b848ac522653a85cc6efa25d3d5d392232fc4f3376e99c1b021",
        ),
        (
            "9e05d37af8a20c7c6eb592798711515b6b8805c3a7d0a93eb2d8dd4f46a800fd",
            "33beb424b4e138d316c11f572fa88d5b95d82d59af509ef492e1ded03315b40a",
            "f3d92931485f5643a27ba5b4c5147d83ffddafae3f4ac405ef5a96a3b44e1e56",
        ),
        (
            "6eb83a6db857b112720e2580128d16c564045ba83b42cf67fa5067242cc1f71b",
            "0533b00bfe9e286b2754ce4509fe958287c604e39d9882155c42fd8bdb9181ac",
            "8a41a1339b2f45eca6dffc5c227329883fa014c1488a9a84466a37cda310ab3d",
        ),
        (
            "e81a444b14318899dfa1e1195331c605a8040b1b47288f128e90f4fd7334ae56",
            "5c074d96e6a75969d498e21109e844ae310a1498aa8f477fd17b59c3f9cbeb2d",
            "f9adcc4dfa3e1fb3da8f13a94de372d11c6727d62287610727052464c60e96f4",
        ),
        (
            "b8c3f66fae6f8a7d76c8d510e12366c415e612c0e35a83b08674f63888f2135b",
            "10019a4c8ab1df9a9caa13dfb804501e44534916e8931143e3dea29f839b84fd",
            "76093997206060e1040d99df710cd67e43705ce4190328706054bf403ad62ce8",
        ),
        (
            "832fa9f07de6e39a85aba014389bec52763469e974ea2c4464a8b4f2483f57d3",
            "32e6c99f164343d6e0b63d486bfbcfd8212baa3a1482c27c443545189226aa07",
            "761aaa3db0c4644eb7b983a9ba3759cc5e6651173bd5a7fb3670e319bff63f7f",
        ),
        (
            "e291ceb53ff918c224394914e0cfecf2c61ef159022fa8882c70c8973b3d63c6",
            "392916e590e48a36a7d3cbd6854ac84fca24a7fa46964d7875f806d9a7888886",
            "75a4c656394e3030ae9828a17bb06f44670d1d5f763602bdf939c8c0e38f8f4d",
        ),
        (
            "f6e2f1aad6ebcf8615b015dec00c6eba48c1da17722eec548944c2acec807de1",
            "02fba9fb32242a028f25887b65ec41be57c1791fbf6d1147d495e0138a10b063",
            "80ba093d967c8f53d2a08ff86279f6f8a3b0e76b155804244d2b02948d4bd8f7",
        ),
        (
            "a794896748bd0922c147f064cd65237c8e653fa4af27c5b92d4382353efb93d3",
            "94858fce0ce4df87200f26a535748f0ad999b2dcf2cc1a73fcca0fc35d4faa6d",
            "ca207c43bb6153555f15955322816b0021e9c49a07acc34f588b08e89e55407f",
        ),
        (
            "9cd64cbd485f91571f66b75ea09f49ae8aeb642f347f950f64cb71fa746ef618",
            "66947565901bc7e4d3d23db7dd80be7d140a3e4a04c0aca14cc35b8cdadf6e5f",
            "8c9c3eb7199267f02b04702d67f48ca00fa68ae6ccfe435c8028ec4f3ec613eb",
        ),
        (
            "8dc8a3d598833b4236d955eeefa968b7804ccb386c0b8138896947fa222d7718",
            "1e2b4d79798f990c2bc8f2cae7eb1c7b82d36b483fc335f5512be69977eae7ac",
            "3a37812903f4fc954f28fa5cd221d1c421adf9e14592fd4c67cfef55dbd4fe44",
        ),
        (
            "9e82efdc6470e42eaca1e8eba959b4479088a84a143424558cec3b241518b6c9",
            "54ca451d121b09f6c49341e5c971eb297f81472e5e60e2e7bf98b2925c289574",
            "85bb671e8bd09fd490217b02577484c9220fdc9b92b002bca278ec4e15f15dae",
        ),
        (
            "57064c41165a9e360fe2878cd1184478544997b3eb02f3bac861b95a5387e76d",
            "0eb00427feb5a534e5fa03317c4b44d4837d491fbd62ba5db7f542a7334cca19",
            "54b56fa57981764477f73725ecfaf0d3e97e93d8b6b9761c0eaa2da6cec91160",
        ),
        (
            "002a34f47a3fa4e8c056f8aba8dee11308688ad6385796b7822ba28a4f85e54c",
            "230314e779239331acd80f77fd714423b423836b20b832c512426202b44a55a0",
            "ea2dc0f5742a163f50370743bdf2868b0405a858642e5e0137625f298183df7a",
        ),
        (
            "11b28896445b157a1bdec515b1e0eee28533895c9a00f2e1d8e40021c235edee",
            "ab2b34b33aa489aea4a1e0d933c1a667d82fa546dde9d99075c964ecafc00716",
            "de30a4717b4ac637f0318f0bbd419919576b20db32954a10bd2bc370b548e181",
        ),
        (
            "5272c486871b26a0986c621e937ea108c2609eb70cd8e176ac72d42e8ca70b8f",
            "787b2bf2e2622a03bbe2580e9d29b05617f3cd4750678b70ce1fcaafd2180363",
            "aeb7cf249d149ac7672f7f33922844d5fc55be35501778d7685f474f0146823c",
        ),
        (
            "936cf215b76e862400456a648f0f32bf6c2c0faa1c98294d7c103bd8eb3eb390",
            "328ee6214df47ca5a8b7997469f36480f77e83cad5d9d215f0a801fa826dab49",
            "6b740e9f2607372e61467b70b358f8f145a6b1589c4d3a191033723783c35404",
        ),
        (
            "653b1c38caf607faad282984a2733aa43d9816c449f764e03223c6cf863f63d1",
            "aaba2e8c30763e521ef6edfd8371f4aa3e1ab3d33a3d1a1a46d848b2b0c1e970",
            "f993817a1da2921ddb5d7bf1e0ec91d707119132360087a8f0ba43080ad0407c",
        ),
        # 006G0178.
        (
            "5ca4a142f33ab4c8084823d4869fddd409d1ff8f8822e088b21ce166db7cd15c",
            "dc6d122ceea60404c4df156b09d86186dce4ea9f54f5e14ca8e37f8c5a4f4b23",
        ),
        # 008G0044.
        (
            "886da56e9ab7f71c591cffbe60ee00098cf01803e8fb94fde6059f7f20fb9474",
            "255ce34da9c1e9b21ba102ece9c6077159bc6b19a385a5eea1f141214209849e",
        ),
        (
            "d1c5e84a2d1d5ce339296e7c9924f9d8c67df940751a19baaabaf6ce7f0571d3",
            "a06631b4c657796175634889acca86f427cab0c1a6fe5bc4f75477d5d9328096",
        ),
        # 008G0104.
        (
            "6a05f6013fecef3ca436055a2a7636ef0c434339babd921b7dcfed5edfc87b67",
            "094cde847edc48db92b1ca59d41b9ec64479a8e1711ffc3b373cea9b533fdee6",
        ),
        (
            "8e7ef29fd63a2159ef720124aa0a066e27f70047a8478aefd7fca99cdaf6a13e",
            "39ab99c365960a8a0719c5201e5dc5e2cecee0a1411bd672073d842e2cc82981",
        ),
        (
            "850183aec132c86f095f1747ad7da232e01177391585831972f76369692b8c23",
            "6e095591dbfc8525fe126f4a2824a75b72d1851d4a02b16b50e7d4e2e232f200",
        ),
        (
            "5c291171a0ea7e408974995a5160b8ad5c91ed765741dea177e8d4a6d520c07d",
            "98633553f668cc59538fbb081c200e31d5852f94e5a1c267c77de42249aa1848",
        ),
        (
            "c3af02d9c70286aeee66066e9350edd0f6c392c4ca9cbae554905adf4f248ba9",
            "9a0f9da82b7d0eed60d56307ad7fcfb10c73088edc41ad89e34873e535e65118",
        ),
        (
            "a79b58a2233c6f5dcdf37024372c1c6c298d3054373f5429367ba5822b2598e9",
            "e7e0938b6414d2071c9da71f8f5a55de1956c2648c2599b25d361995bf60ba44",
        ),
        (
            "fea93be9c5a29ae79b15975c803a11d3ee13460c98f4988fc6eb13884b1c4a4b",
            "c834d7a4eaefbf10fc498d72bfc6106ccc4780bf794fcd3fbc3fe474b66f4160",
        ),
        (
            "94e5a115bec130934a82e6e91c95ebfad758af9eebc306615b00acecceb0a4db",
            "07edb5e62fbdeabba02d2e77dad064135d68ac71963a2918dd62e72e5d8453f7",
        ),
        (
            "78b7fafbef669d2aa3603d1c6128b75c7ea0c5d206ac0b19e2297ad3eb71d09b",
            "0edc6680f325eba4a203289d3e4ea78bd8226b9ef50b54694b01a3cfb87f6e4d",
        ),
        (
            "367386c554f6761b2aa627297c8e9ad4466acc9e507b125e5764f64ca0649001",
            "aeffbd6f49e558c21839daaaa1bdb7b930f04253f7c3b1243b0594e603edb140",
        ),
        (
            "836f09df6dab42f2f9a640e6606eb7dbecb9d1f6b39d6c92b0ad8d440e12bcad",
            "3d3b85f05df5b90bb22b77785c2965b2a3c5e2109682b3f318714a9910a97e2b",
        ),
        (
            "2a45554f4f92d002b1485343dc00154239aa9b179106841ed40f92f5f2cec733",
            "17a0d6af0fa8795fc670962d9dbc49676046f077a8e57bbf60fc7b09e5c62722",
        ),
        (
            "c216de5147b9a6eff400e45363abd8e421b86f21154da207391ca25a4063dcfe",
            "c7e21305ca926c5114173cf7a48994c974742f07e0429f4c9f049ff284fa6a0f",
        ),
        (
            "e0d58da6de54207a7b12973262d610c8a35ed26e01e7b4e9a8a174e9fef49a89",
            "83a20968e8ebe21e274486d940d4cbbc1bf13fc9eb698765c2bddd57841c4509",
        ),
        (
            "6e01ffa650c1811af9faf98f9fdb5dfe9657a5b63ee57fc54d448e0d2b2857d1",
            "b4e4c33ceae2d4f06ba2a6878fdfdaf2f02ea1d529bee05b3afbc9b334a6aaa7",
        ),
        (
            "2c167b8a77fcf3f8be2b72b558fe9b514f3d51cfc0401fb6776348799ed61322",
            "196524ab725ec2895ccacf894bb6b5cc2fbbf0d8e5e6976dbe1ed00cd4cccfc1",
        ),
        (
            "350576279e0ff584d455be111fcd3eb15c607eaa0d591b685d42baf4d8f38cbb",
            "97a7905370565fe2d3f2a1c2b2bcd60ed546a3bc1fd489d8ebc429d42e4ea582",
        ),
        (
            "3718aff47950a75ae2fae5eb8aeb355bf577aa62b8fb209545b875aa1454b296",
            "30fccce5dd1dbf070f1b66b856a65ce0398b26d5a8894708e8326e51bbd90f18",
        ),
        (
            "cec160cc0754a7afb2f165ed5947040cb42cf22b8d1d2d7ffc0cfd7767af0ec5",
            "7cea73f77c2b323bf4d459a0f9082c84a8145499f3ca3e88744d14eb726967cf",
        ),
        (
            "f0ed85967aec8c9431aba66400bed1a022b078c895137d300d04091487e85996",
            "74437932fa7250015555f6e486b6b6f161f1bae81a2b5dc11ad7db63b95d709a",
        ),
        (
            "f7adb58b029b2ce3da9fec778baf1c4b02e38599f50829639daacabf6ac5e8a6",
            "13c940e7697b5e5db95883b8a79d5181d99e63fe2c4fc0746e96a46ec0162071",
        ),
        (
            "f3147d006384edaa27154a89f31cb3f5bafcb3f96a86bbe98eefb838540dbf37",
            "dd23934ae59300eacabd36d8a1f07d604db451115d76083f0e36578058a84cbe",
        ),
        (
            "18ad9e38670428c8601a19072ea8192b37f02c01aa5229aebaf14b432e1c8b19",
            "877c5d80d4cf13de0ad96ed71f702b68cc1043ef1b671345fad95f872d4f2711",
        ),
        (
            "805435fb3c3dff5b3a1a995f1950c3ea103ac97889f268857887cd24709a6573",
            "2dbb75252e1a509b39c8717a359a9d6e2d0c5b8f3cc826c9978f3c3ff446f748",
        ),
        (
            "ba266d093720e42d25301dfb49b2f1af11fad87d8da0aeff7ed3cbfeddc3cca8",
            "8326349f6632aa14db789e939fec1d16137938c19265f0782221624bf016fd5e",
        ),
        (
            "5d7d48086e0dbb78afa012a07c223486ba1ae5389ee1e148dbd4d07791c506ef",
            "229858b9c9e1030143680355adb58fa5b54a8d0e569d07819a90b0c84cd46f6e",
        ),
        (
            "60f0913dba5c22cbc75c39c751437b0fff94a54440cdba301f3a377a65d7df4e",
            "28b7c8b51716dc7bb465e21a2fdef0fc2a3c503835657f7c257b93d475ada77a",
        ),
        (
            "47e179265c3c00afe26dd1a9a08395b70890d01f7f4fa905a09fa88639f36357",
            "482dac20556bca8898a8039a48f845718957d54c66582934e6280d8fa9c26caa",
        ),
        (
            "abad82e7b045e57a47bf40f9aab7cf64766834a4f3d4e1bd0d1c62b5b8038c15",
            "58fcceaf397c36d430daaefd90e5ef0eb82c39cfacae91b66a9cc3b5c29d414c",
        ),
        (
            "b335aedd0a339ff9a96394ca79f0cea8b250b4cef55a3479b008d2267b62f799",
            "9e69a8735d45375a393558722f356cb5050a2b8951052b4adf0d9cc20a4727c2",
        ),
        (
            "00e1ce582e424765d83f74fd8107cf248b54b671b9030403c87a293089fdbf73",
            "c25766d43389d95020400620a5bdb6f99d9041be15ae5516404e93f6ad30aa59",
        ),
        (
            "c014dba95234d7cbee0ef06dadf7dcf50e909dd39bf1fec3a9571bc70a20ec16",
            "d5c9e8f6aca823b38b4156dfc50a7717379050393d8c685e615d5f30fe451dea",
        ),
        (
            "2a0bddc40fa838c0a28a8225d6ff0c1123e6dd9092b993c64e9f0a70ef4789d5",
            "82862d57e788413cfaa93a595eae4f6bb0cd78ed86dd07d73edd03f42846b782",
        ),
        (
            "9ea640268491ef0c1bbefc9dd5b4262cd294847ba0a97530b96bddff8b0e161b",
            "ad85e10c8a6a95a69b997c362d9ed8d6e9ca4a8af78786ceb4543a42a08fab88",
        ),
        (
            "ffb673154f7b4192dcd810ba7727f0b6d16bc925bb7d9d2347ad98a38591d26e",
            "d86fe6e015170ef52a9154bd31bd148bdbee702a0f1266b1f518f8d424e5fe96",
        ),
        (
            "40ddb75d2200f31399f8b67688a13a768c3f699933b42cb95ecf3ad028382d6f",
            "9c31ba132ab8fb5349b2a4a886b86e61bcdc251c732c781562b84d308edaf9d9",
        ),
        (
            "64c61a88f075d8c158ca0c64f931c5f47b14324f19de1a81bd07f9a93a624b81",
            "f29454ca4bc4d113185861ad337fc3e5cc929e4731afa2ac3252beefef519593",
        ),
        (
            "aeb14641fe61001a4fb7b40329d15bffcf8fc36851052f4006816144b36948f8",
            "d9a6c27fb21f238012e7b40805d0c8ec50da5a05a1b1fc41c20c3354456f1b6d",
        ),
        (
            "6baddff626632d4a2aa57d4265447475aef769bf35093ffa728ae60ca7362fe0",
            "768ecb6a80d4e3e25edb73fae768961e2e122e7ff7f2465fab49e0073f4e7732",
        ),
        (
            "c576ca47dfdce81052e3ae348cbdb612eb92f70e525a5586588998e38f21b359",
            "af6ba9938dbaf2d65faaf49f45f39a55aeb8337f7533dffbc5abc02bffa78efa",
        ),
        (
            "fe0da0ee4160f15cce539a977e93f4a3198aced4f6d20e5502d4f3b87855c8d4",
            "e8be281af507ab389f65c9643ff0c240d6624cada8940bdd555b095f1d3c060b",
        ),
        (
            "1a9e04ac25aeaa1c9f3f64e00ca558cb3def879d225fb806f40885780833c937",
            "c5a3e6d0c0b679b33e44897f60c8c68d1dfe65cd0654a883c3d6e11e14935b6d",
        ),
        (
            "7547c4f7a78c36b6d9c80068f07cc1972b54b8313b9051c745361e8048eeb36b",
            "dc9a0a5d48cfd81d503990679b9d1e2133262521774e7d64724d3f65bce4e7b0",
        ),
        (
            "d33cee51f3ba4a08042f313c95eb1bfb2a576bc7eb267840f7dc5b2ec434af6f",
            "b34644c349d53436e8e84efa03d2b145eca1a17a42d836c810d0081e0e36d2ec",
        ),
        (
            "f93024c8dba22f8242e4e017e7c4df788145e06e1982f24bb006e2617b0faf25",
            "72512a0beaaf81f92c5131e1dc69e8ac26442ea2ec9b1dd9ab2a7f1565c6f336",
        ),
        (
            "293b178c71c30f1f29bfb0bb21306734ec580375bbd7ddd64e6d61d5451482c4",
            "c3b3e3f156dd27731efa8c05f6f6651aae35c9d371cd499cbbe3047ccc1ce497",
        ),
        (
            "1cdc100a52b86657e24f28654d04a27916f9a99f67bdd68835a20733ee992661",
            "04faa6c3ec6eeefe32e24a5c3b870a044ff99172d143f32cb0048e53173d0e5d",
        ),
        (
            "80c81536646ff9040d172737aa61d88ef40de7ccc522722f252bbff7d217ce2e",
            "f4201904d791cfc7c47b9e6e3f2a9ea675f96726f981e83920452059ae705c71",
        ),
        (
            "6d0961be0ca071e2c18d918b883eb2221de20e4dac2eed21fc4070c631957d68",
            "051481f70aa6414d4413df6f8b97e1f365df5f73e636f0ff7432aea53ee20cc1",
        ),
        (
            "c390d40b606be4dfc539cd8a8ff00cf5984b299a580cb29d9317af59ac4bfcb9",
            "1ec611a109924ae70fa6448224881bcd42093a490aba3aa7f578bd589cf2a612",
        ),
        (
            "c31d096af8ef93b0f5b105ac9a0316138286dd9a292bac475cee68f779e9e415",
            "e13092b89bde9bbbdb8105a8b88830f85ed3464b445dfa3e9f9193e55e5e2d46",
        ),
        (
            "e5e79381f2729cf4a04cf124ff5e6b90f39780f58adcae28bcebd88e503cb27a",
            "fda9b7417500cd88440a937a193d982bb1f5e38fce5c451e901dca89c4bb706b",
        ),
        (
            "8dc709e07b35b0b389d7524552891a29bb4464a775db1f2dfc8751dad6bd72b5",
            "aeee2ff8a169e5a01bd0eab2dec2d2c694fd662926d2872b93c0cca9c797b5d1",
        ),
        # 010G0057.
        (
            "2bfc245c3177c20251baf92a8cf426f4f9c56c44a1d2abf67afa1d4656fc70e5",
            "9ab49f758eb9e9c926deaa2f96d91de2d1cc9780dfb9163566a0bd449b515dbb",
        ),
        # 010G0170.
        (
            "fc91044d48c6380aaab0f1574687e85c93d62f2df231a7832a8943269bf2cba5",
            "180b1274e3d8a398e20735d1e08d9244480cc4e932677089ecf2fb019f4bd8a7",
        ),
        (
            "6e3b01cfa8b4bf580fdd3a3b50e43e1ff69463ee824340be28c7c1c50b98f5cc",
            "cf14d52791307f6f9596c009ff311551a4521480d0ddf78e82f4c5272bda844c",
        ),
        (
            "fa2196773a5ce4ce7daff9e76556d961150b3faa59c83cce2bc7731ece332960",
            "f76df71103dafe2cde5794081a989ac9ce5acedd438a9592138d7c46645eeefd",
        ),
        # 011G0201.
        (
            "23c31e21a32676695b40b65147185020ddad2a977d850ff26e7d8f864247b28b",
            "0eed17a49295c072aecd322ea0f36b2fe703bf0c47d2f41fcde94d09912b8407",
            "8d5d2a205ce8a421a4c62912a3c46f43599cdffd9bab7e147fdb1f9825257e8d",
        ),
        (
            "f7c424b8759c1965d06b396a327d4fc62f6c121de15596cab71b774969304a43",
            "9581d9f37cf2a7f53426efc8357e9841df5f33c0f4683c7870f9bbed077a75ad",
            "958799c34799e40a75f39ff2a5bf88ef7d6bd0294787124b020b33f4fe7b9bb3",
        ),
        (
            "948a4b9e401256c36d8e56b5f9392d51ca5c500411266ed429af74baea258ba3",
            "352074ba7af8e67b43f09f0c64f37ac85c1ded30e2391e104f595fbc1288d4b5",
            "eb7ce51caca76e865e7cb9967ee6c026efd36adb466d317f1dcd884fcf48da66",
        ),
        (
            "14a0c34e0e7fa61b7072d004ae603654f1fad310a447695eb1dd5622e3ae5324",
            "81169d2d41d5e30c5c6afa6b788cf1341ca3e44e35d0fd1d60c83a737f92aef2",
            "9650194515c29873be3e74261f8c137d42ea17da9506054b61ad6e06ba6bbc6d",
        ),
        (
            "38f74ae46564e106ef9e64b597ace254b117a74944c882ce5c8dbdc7bf083ac8",
            "5ffe5bba0f9f0fae0ae5f7b1b2c376e9d49e160a7791cc9dd2d0dd410e17e766",
            "86b98fde79491bd1d6135b7aa055525b10cd2cf5ff49102f5e9f16c62337b2b5",
        ),
        (
            "2056a2f559aa91628d161ae9b41a59b66b49b4343e381123fff9a53a81c317b6",
            "2d3341ad61b633b1ce604cb7064b80e7f2cbb96066e110545d42ae8b6c788743",
            "e6f2dc78de65dc2f27925ab981db782214daab7bbda7b307e5ad8c1ac3a3a0ca",
        ),
        (
            "8fd734c17546172e7e89681827b7bfec01a0fd899f75ec7d667cceb6d08f6c64",
            "487355ea5c5b9831d5e6a9be0541c66992c1fd5e570afc9a5a95a2e9b4a94953",
            "efc0835929eb1bfb83694e60610e681093928c71586cb41e60fa4212f552b4ba",
        ),
        (
            "4d91391ef1bde00a73f56881f3d30e967a1a4a0e26fa3aa2801d850784a6b159",
            "5c12503445c1947bf57fda0053bb9062ca54b7849b0de9eafd62bc5ec0341376",
            "a2e38e52993c8f370e843f0048e76dcafa70e160289febd8c29000cc9808d40d",
        ),
        (
            "2e01a501922ba3b8e799d2157d9c392709f036fbd91b6c2c64f39b98a79105c8",
            "43aa538fb1ba6c2a2157a51e034b55686dfbdfdf1b77a459285f7f0303fcc20e",
            "abfc5dd202eb2e23ff15e54290e213fa5d0a5eda3a90eec1989d08df80f45333",
        ),
        (
            "19eff962ad222b37bea5260410a490a4961fcdf97aa7c73a4b3f5675299dce69",
            "7db5a307f9e8a35b73f069053cb8234614291cb569ba83b0f3652480e247e56b",
            "9c7421a5052ce663506f56f5457dd22bdaabd707d684bd8924a721cc4ec0aa2b",
        ),
        (
            "d9e742bf15764e559fca0483ac6382a823f9607b6c476f715161339b343c585c",
            "65c145f701c428cdfb5fa7f5b91050b6dd6960f4a355799f79335d2f9f472d19",
            "d341f3a5432eff4b1d4d67a8df79cc004bd6b016f4750edc2961d5e9d609b47b",
        ),
        (
            "d336838dee6c3c6c9be85de690a9c4818e7bad1ca31eb7b2b1af293423853a1f",
            "764e94bbb9b39637a9790236d9b080bd66ea4a845226780dddcfe8e245ffb2db",
            "b04abb098f029fa95f1fbeb82eb9052788fb9d0e06289821a28542bd8e642153",
        ),
        (
            "2cf2e1f7705ab84fe6aa66464f9d5e51ae2a21b4ce798322c81e6d8ff33df3e4",
            "874673f6f024296ac0374b873ace6002188336b5f4e9948b2a41f4c5757d44e7",
            "fce5d0d52a0041f8870d304a3324988ed1578a6ea79fc350c3563eaa83f339ac",
        ),
        (
            "f941329dd6593cb96f74b22157ed950fe7d2ecbc2921de46aa3179329551ab28",
            "5640580293367c8c7a8297ae8b1ab496d5ddf86037b296d75f4f34bf79ac54db",
            "7c437bd66cf38ed1fb1d6bcc99d5249dbdc7e82110c92adc5111fa1978bd2013",
        ),
        (
            "199672b45ab61b15c1c86674a849017d4cfd73d28110d69802a443099f53ecb6",
            "844490b74cc641d1746b56008728c3d518d0d4dd1a1037ca5918d25d31eafd30",
            "ef4f57d9a263de2972562c711baa97a86e785d699dc8619184e392e845810f3a",
        ),
        (
            "f0c6bf17286f8f191b7f9329bd916a1d1a24970b55c36de4e1dcd9a90f8e16fb",
            "845772ea534ecdc730d465aaca7ff0a29f4788fe172b908e8c18bc758d541e70",
            "b1af2a45abbd00830d9a2ef112aca8a1208e8ed19344a93ee64080ad0b90bc39",
        ),
        (
            "fdd99c8042b0d2367729c9d05461434ebdc73edf05f881bf9c3b212110db3955",
            "af1b636ab936161fa60723e63b51b2773dab69d544ff94fef1908995f4e9b5dd",
            "b3149312488491eb6a659fba591acb8faf6fa8a0ce01a8fda9386aa1a57b86fc",
        ),
        (
            "03d361e6a071edada3157dff60e962e2ec017b29e195ec177793468e12c8ccbe",
            "498167dbb24d9e19ce895399c0b19629e0b9e8fcd36e4ba5c4d3f96fbc518467",
            "d104492e84b2dd2c58bed3a71a73d2fe5c1c0a2a8444a25d6be3a3fcaea6391f",
        ),
        (
            "7f14102bf9ff669b3e56f32b0f33c406671a54ca9803e9bdfbd48f57fc648cbc",
            "a1055105eb8c376d4f773334c8ea9ed450216cd713ec87cce8d86f7ce8128951",
            "c08d412bc9735a5b0b6bb927cb39019856ff975814c35a94bad6601b74c44696",
        ),
        (
            "477b137d8d2be76529ffa1de9f03a027c307c1e1e5ef4bf3607481dcccf4611a",
            "169f6d5e99c2bea221da8830c7f197de7ec9e9dbb93e94f4adbcbc8f5bca0492",
            "e94fadec9269b2e1ce40bd88168879ff5fa4b501f1eceb0db455fa760e2b40ab",
        ),
        (
            "a1a3eeb3f1c06a8ba9392c078cc37a6640dc490727d3bf962c5d441cd2e685b4",
            "c557877c9b13e19e8eef0a4403107993855af7351755c35325baf44cc549631e",
            "c8c90d8b62b0f0944f99e6d00e5d9889279a0de5da2c5bdf5838eb7a72f24eec",
        ),
        (
            "207b929cd0a3297687fb37802207e8daddfc88c9bff2c9462afb341f98186143",
            "eab0dd02187cf2ba7437f10863d03ad7eaf7761b4dc99e70247480ffceb8d0df",
            "fed20d83ac666effb9c2b16dc3086ce9f7451e7708e52ad7b8c7a031a6d6398c",
        ),
        (
            "6a5b3c4ff9b53a804075d8a415783564b993ed0b15da8edcc8ee20220bb6084d",
            "bbfd249516df46895150cf45cbf10db560f57a4f70dc7d70fdbac034d2fa5ae5",
            "f40797d44c6de542fd83356642862c07b61f9605ce14542661392959a16d72ea",
        ),
        (
            "09f660c269e7fc35e15f31c5fe32a7c2b4d93dc41984ef2a84a7e6023a06fa5c",
            "2dbdfd39d7039efae96bbe304dad3557366c8909d8bdff8a24d9e0a5626d6fbc",
            "aba33c11d0e0168e04cdce0ce10cebbeacfda9a5675aadd7d5ab41bb52c8d6c7",
        ),
        (
            "68490ae7ff6376bd071b9f540d0bedafdfbc310c8ec3778efb9f1cee59af1155",
            "870a7c6634416b18b8057870a8d7c108eee5ba3fc986d87d0785ba5fbf7fd2fc",
            "fda56ca670a7a8fc7cb70966da081506a802515569d9007cefe3b501c8eef0bd",
        ),
        (
            "81fff611dfa1cef1f032334d0452dc68aa9442df8a97e04e5b08f1bc0b0def55",
            "1f6692f6427e27e1b23eda9c58df4f18a3284ab123efa015e1062a5d2390b913",
            "bc5acf7262862d44b22eff6fabe9a7b6950f74ce0581473a5514ef3afd50c8ca",
        ),
        (
            "41bf502ac293d117debed3e142cddfd1076267bd78868326164f09e1bc2c60d7",
            "9175d31ab251f4018eb5ae4539f93445948100166f1c2f99f56d4d774323a5d2",
            "e7584ba80379cadf7a799e3a2f8f7d5b9ef323e4b5268b8323b5979bb6650d81",
        ),
        (
            "442ac45dba7835ff1d203bf3301c590a5b12abea811c6e1ce149dd4a1b5365a8",
            "083ee66c3e6439e18c3a38cf6bf0864c79ecfabfd260d4cad62e8074cfeaafee",
            "f2de30c5de9fb2c398b590c957a49383e35494add23989112b0e666e246367ba",
        ),
        (
            "fd564faa8ab5a2548522d99e2b04d4bd5c606798769a4822ad60e309f7e859ef",
            "baab92a01945e7b917e2c9a900d94e9300d82ecc5e416a20a1398c2fdfa68982",
            "ed572ffbed79ce8dc82b4e400eb60aa572c3c16cc4df70e755897030f9287921",
        ),
        (
            "d9341d10d5fc48b97318fd95d901b5186414aeebc7a8ba39f14cac0e282d52c6",
            "372b76d7b2e89fe3248af90df6f762c703bd353a3d98f73a75b894acf11b5f1b",
            "3c8a91a8ba719bb6f9edfa1a61727fb88f287e681f3803b7f5055f684f5e8bf5",
        ),
        (
            "e87f6deef6146f7a73a295964f6fb8bc3298fbd593434f7fa2a41d9d2ff48bbc",
            "a09cee23040d704525a09aec5a46b75472c26bf7d6331b8af885b939d7d0b28e",
            "bd3b216ed089ef28ca02deaa7a49da19a3941125b6f8649060cef1360d8fb86b",
        ),
        (
            "b080253830e95de8dd7c2d2d09dccf97788f6785835bc8e911291a83b53684e4",
            "0d6dd85d03e1f4f9b57c29b6a55f5f426bfbf3794a726b7bd8bcf39ce6dd6ae9",
            "939b1ef99894d6c7a0dffbca53ff8e644a87229ce0c2fcf2f0faa8009321b3bf",
        ),
        (
            "5461eca35d0a76994bb1cca45dbca559cef66260188e72ecc4a7b4f58fe9503d",
            "1100da462f4c2d67a8f4e44dbd8ac243c22e07621fbd59e3b4dea7d2b8f0f39e",
            "b3a40a5615e2072549fe4b7df37eb05c6177be0d97325cc812b9d3a6e2a765d7",
        ),
        (
            "0c34f0f56c1dd2f42069b21736477c2c6439c124c0c550329de7a5fed4b67cd5",
            "2c3fec6e7ad9316678c3562e28cc71f563970d731ad074d6e947bac14ac55a62",
            "e56c39bce9a9ee9c8cbcd65438be5aa7ebdf3621d2494ee3513d3f524b75ba96",
        ),
        # 042U0262.
        (
            "5117f4f66084cbc353fa9cb677bce14030471598aa3e3c7bdfc939f32912b639",
            "1452aeb2d55a92a38d5085537542fe298435c272f254ac37e6f272222c839af4",
        ),
        (
            "7182a6a89619e69255af2277a8978e56c3346b8fa7ae0c05cf07e47d7fae4177",
            "621ee9c808a85fc01e00b48ecdff630c55a51d84a0db0b55a88f20e08b397818",
        ),
        # 065U1124.
        (
            "b16ccdf99790f7ae903bd400fcf3de767c94e12a11202999c76e4b36aeadf4ac",
            "52e1c58b081548ccd6546108dd8e3a28f72fe39d7728bb2320a4445c105a95a8",
        ),
        (
            "0b18e27c8e18b35bbcfae86d5c08699405b45a93106f832d953aafdd7a3e492f",
            "be1a5d90ee26df481d541889d467877b51f6dc11e7d893b6854ad3aee0aeec4b",
        ),
        (
            "2ee196f64f27506522e1685ea2cd8c6a920c8bb1a87296d1459a271996b60c36",
            "e55a2b650f2f59b2f6eeeeb9e607cf0cd923af42d566a9c257dc51ca6e8f1529",
        ),
        (
            "62ab2b8f387aea544eaaa483879eb0de41912d9f2307ad3f82e4e1006244a97e",
            "7e11e17a2bb282a650818ea759e688575a9b446c8245fecf0c970c58d7a5f0a8",
        ),
        (
            "641a43cb460a982778660b11a3f4ce12d547f968a7ef87d4e4267ff4750086d8",
            "63f0f68bf076bc6a97e60138a9707aaf756d8e4115644095ba7b655968c3ce2a",
        ),
        (
            "93fa845a10f70d831d35ab4d5ad1d9cb7c6cc4b6754dd280a5a617cb56e4d9cd",
            "0264b47928fa11a634449aaa43d40dac35afe73175e777c81f0f640fe23a4e50",
        ),
        (
            "2b094830bd6730066851cace6ba82e680a24dec070e2d2d02f0e30da83799096",
            "4f017e5b978ed7f11e865e6761c197502c96a99bebe4a7349021160fa7d465c6",
        ),
        (
            "42e92e5d8f12181bffd538f629cd4d5a93efafd947da60dd860ee9ed0702be7d",
            "7a143639cf41db312228214b919f79b0158d06829362ba928e643761127de3cf",
        ),
        # 086U0131.
        (
            "248931f759251d86740e4b8e53ea1d13eaf23a851692b1da7d39a77e477cfbea",
            "c2cd3e45177a569b46812f4fe8bb19c30978d3b5d5aa7828726458015757848b",
        ),
        (
            "bbc7f3731af320281da251a41c701acf0acd449fbbf2450592723f50ea2d248a",
            "f87ec4f42ced1df93a46cf3d55f89d9698df7eb59bd6e91c173a324af2162e71",
        ),
        (
            "cf614f4745a5bf432904cfcc37988914b30880f63153cea770d836d3bb86c59d",
            "8c4d871f806eaa2e6ad11caa748e08e1ac3860933120e17486815afd345bc57d",
        ),
        (
            "5eae135eee6c38077b7b4b448331c4b9170858f12e4deb93aac37bea23cb47bc",
            "e7cd492c0395107415f40327d73cf33228a3076454997c637e410194478f240b",
        ),
        (
            "167398ac8eef89643abb01b65d4e2083366470328151cd57bb233975406a8eac",
            "1d86903209620f125ec5b8b42660dff9c23cc577b27371a41cf07f245db75601",
        ),
        (
            "4787c36f445964c30ab38481e94bbe0cb5291fd410021bb25e64859e528a8311",
            "a76496c9a637f60741e1806163dafef69571ccf84fb035c3a69f6a451b4f2e97",
        ),
        (
            "df0eea8ad49041cf63d13f96ab317843b751f5eb538a3a9e92186873c9f0aa15",
            "7229f881ec110217d699f3d5a0dc0733d79c9e162d80b232670af71517f764f6",
        ),
        (
            "38638e3fc1b22beefa1b3960e5e4920419098f2021fc45413b58ebd5d896906e",
            "920f43855a366317ba216e5078f21ce3bbc4f7933eeb7407e473debc8da10314",
        ),
        (
            "7cc8dd327b949756d0ad0e48c94eb8f2a6d2d9a406ef3786b29086a691d464a5",
            "dc98446baa89023b7aeefef118d474080ac53adb70d8989126bc2f60c8cab48d",
        ),
        (
            "041a06097afded975daba999813f2c01f516c03a205a02a9fc3703ec75429543",
            "23488c905a27d7ddd5e945a3bfba54275fbbac01c90e28e3aaaebbdf0ad293a2",
        ),
        (
            "62a914f3b65e27ac3bd039975e5ae6435fd0573e85e21502642940959fb74db0",
            "2b41bdcc6112dea854bc8fd0f7336fe309b7352d6a1db34760284c1f8abcef34",
        ),
        (
            "4ec0564efcb6597e6a367da97039abb7ccf0b7d945f045afe8f970743f17daa3",
            "672fd4b09bd1c4050f179ef7a1ccdc081ae193e247da1b0282a65629da0cea47",
        ),
        (
            "c339505ff0abb4466e0dd8e17d31f3153478ccabda84dc896ba0e78b3eca0e1d",
            "e5378cbf1eaa02c59cd633a564e3639386547d1dfcabf9b4ac50f57ad8d4bafe",
        ),
        (
            "dc358c7d03ed4cad07030dfb36a29b708d4b64aefb771a2379dfa877055f67b0",
            "1766f82aa592ceb4a5683ed9cf25d85238779b998d0f41735dc30113e7c6c152",
        ),
        (
            "8a4cb5d729dca7ff8dadaaae6e6f5f46e15744860c617a5759854f1be560ef92",
            "d3a174cba747ac29300c2625fc7c45e86fcc083b84b72dbd8dd5d8923b447445",
        ),
        (
            "d6d8d9fa1bfbfdc7a1ed4c8fc0a8e7ba80abc091eab1f5740eaf9bd644f5dc88",
            "0daf55f9f79e5c4dcd67560b44bce0388fedfeb6c3d573f6d29a46e57bf2dd98",
        ),
        (
            "6b3c2a718fb384c6a9c4fcb1909ed7bf3c76c9a9004e7438d3a0d159728a2f71",
            "83a0714cc3c076ac733a5cd8ba22bcc205ed9ffcb2a416fc881f1316a8ecd2e1",
        ),
        (
            "5adc00d9507d2743ed9e70c972fa8a4904e9af43d599d6d818b591b271543e06",
            "a9fc8cc5a2e518baeebc2df756a030eb0ca071f106bbb9bfabfb56e29027781b",
        ),
        (
            "05fcd0496f9ddcd7443917a52294a2a9fd3144dcffb8d2625de6455b211b42c1",
            "53e5fd5b25dfb5cd6dcf9137965a4c7ff77db7215a2843cc8fd48283604e2db5",
        ),
        # 086U0917.
        (
            "72fedf6a339ae4e53cea27fbf98f2ec472c7345a36f9582bf6a7416c74856da1",
            "0b6026354d68814ffc3d8936d5dc35ae9ce4f57dd62f0a77c00470999ce5fb97",
        ),
        (
            "1fff3d4f4fe9e3b3920432184a0168044ce81e7d060dc2ff8e6f5fcd430e0232",
            "867934b6246530620502c5ef981a105a7336ae96dda8a7666b31cbc937b0c410",
        ),
        (
            "988e2791455517a8cb23d50232de370825553ac4905453938dea3f3f2acd3e72",
            "69c9220303e826067fc9cab6e0bd5e62c15b832466486441174cc0fd73b89e87",
        ),
        (
            "a4a5dc55cdf7ca4c878e87b41403c304715e66195282f85d13daf1f7b00564e6",
            "ad6548ff59cb7d055dbf2d2bcae15007b295e72aa893474602cf4db9ba9137f8",
        ),
        (
            "9048cb6279cc929dc727fcd74dd39790a77c304d38c82db73c7edf3de399ee41",
            "2dad5f18644d0eb6e96e94644cafbb9a63918e59bdb600818bf18c1013c3155b",
        ),
        (
            "7ead05d467d6b8d8a7e564dcb2c6ac16f1ebf7e173d07a50bd50c970f1b93ae1",
            "028a8b88ecff9cd6e2d9457ec3f7e9b6f61c9a2e8fbfda50bb8fd43e0a080ef0",
        ),
        (
            "532dd784f620a18d312996ff398a4196bb3bd61da9192646a4d412a819800deb",
            "1a87c71495376fcdb0b4a4364082b2e7d3f3faa04989ffc237160541a39be938",
        ),
        (
            "c35d5d297a3bf76ecc519c0b171b6a9a62a9211924585d994d130b8143367faa",
            "9c2d325c2bff426146fbfcd353ebc02ad206a6f34ea377acfe5c57dfdb3e299c",
        ),
        (
            "a62e9f4b4dba08d5e52fb47e0028f747e35c1186e9664606166da89d2fffe790",
            "3b62862be60bddbde33ffaea8b00e65238230a96ea5f0756454722785a5e9629",
        ),
        (
            "ea56706724e789ff6478a3aef008323626283e0a9cdc18cf09f426ed1cfd1e5d",
            "f5b7eb9af42ea0afbc921627b7ee45c42a0950198e05189a4b5c5b816e1733f3",
        ),
        (
            "0338a4817977048a4a5cb57fae8a6dcf648b9538e5365c72a98f67394bd5014f",
            "ad037ef3b63c30cb86a5339c29bda51ee72699bbd605059ae56061039af3e91c",
        ),
        (
            "960c5727360e9e27335881792f73fd9dff73cdf632ecb4a21ef981d56c3c7277",
            "5b3dbe94b2c6923cecae639a07dbcae70e954c69c333f479e9d79875cf322c7d",
        ),
        (
            "26d9ee8de5a2e7c904c6ad4db8c3a2676044fee321000669746e4df1c759e200",
            "a07f4aa26645b5108df64321879d1db0f8407b402292d2b2d9d9348874ea6d7a",
        ),
        (
            "6a826d2a585654710b778d1dec205d64ca6b488034b09cea80efabb873950a45",
            "b014a2c453ea3647ae0ec8b19d37989658a6986bbce9d5e4c6e56335ffe583b9",
        ),
        (
            "6478369687b31645d74da7dd7dd26b12a941c4bc5d024b75516eb1d813308a7d",
            "aa8499932ed95635c6d3500828af2c83d350fa03ab305ddf4574dd50942d91e1",
        ),
        (
            "84af0dc6a3370523df7a20fb0e342c4f9c2d0c73bae1b85e9f69c579dcaaa4b7",
            "54befff9fa64840cefbae1aad2debf53acdb74bc2dee42558bff6f00db46f9fc",
        ),
        (
            "2d1403cb42e316cd9671342af1fc061b090e8a201f116f85d982e336a44e5e52",
            "e2c5e1053ec14af51149d3a50d66315ea131e7c3b9323467a971f8ac6d6395fd",
        ),
        (
            "7cf3b78801eae91dcca2a816a67923ff360170f49c6bae37f64f0a3b06db47f8",
            "89c54f32da3ec4eb4fdd3d954aa3d794d8e9c6dc543589e6bc6fb2a92c83b475",
        ),
        (
            "02e89d8a15df220161dc4179e9e3a0a3869dc5eca360a6164c1e2024b604767b",
            "8e00ed4e4c6d610e188b67d7434319c7b6ed06b45d870cb526c1b1fccea5c393",
        ),
        (
            "78836ed2e2c1606a14709ac014add303b8d8909593ff640e4efd42e2a05850db",
            "57ad600fc0bfcba4f31e4454b2b57626e1fbbd8eac6f430cb1c0e1a5e135753c",
        ),
        (
            "9de2fb28efb016365a921bd5905218dba9429a715b05f9422b548ec7848a6a62",
            "20fcecefc274062da35cf645ad26aa39ba95cd46211599e5fd857409b78beb21",
        ),
        (
            "95d97108f57d57c55af970002d32b81d307742cb8e5f45d6b7181b152f5b315a",
            "a2cec49c8dfcfc38c22f8d9a4a1de0256ca79cb3c4bf5638146b6b0b882c9641",
        ),
        (
            "0f5ff7f3e85e4fd4bb82e5c62243741968ef47c9199fbd496fd6ac49acbcd386",
            "504c1be7fe9bd57da148af37f00c13c88aed28bb9bde5306f1239d33bd9c187e",
        ),
        (
            "82e891a03655c97bdeeadfd816036db18fd693fdb0f0aa64060851c8e2517270",
            "551cd65ce490fca725391074b5decd5a781f4956352f58c71a2cc9865eae82a3",
        ),
        (
            "ee66bef561faf7ef7c51537c9c548729235b3962df3bf7ea09ac6bbfe1d84cc6",
            "c78692ded0986064074d75d3c7ebc6b87a1602c744f19b26b0f0a2745d28e583",
        ),
        (
            "030e069752bebb7952ecbcbc3dc905eea20cee4bcca742e83d9a60153a101599",
            "42d2ea2ab5033056d4236310ae9d516ee04180202ea222387ca79341384baf1c",
        ),
        (
            "995c41fbba702101ccce7a17616934dad243a23839ea88f5def720e39f05acb8",
            "113f08dc25e34c6fb4cd572421a31de92439e7dfd3369032b8f48c32bf4cbbcd",
        ),
        (
            "5d9b4e1fc75d99ccce95ae6ea8d8c888767788f7d59c548e3f3193c4f5dcf091",
            "a1e5bffd35dbf87e67a07d63533c22399e31c3c480b53dc2ac0f1767a1d4f909",
        ),
        (
            "26d1210e5696df2cf66b5dfea28056d0cf6c989c6c27cc71970268d9cea3186a",
            "6085e8f8bcc3a3fa82c5e4e56a57f22bbe0bece6e2d36676e30a3052deb65ae7",
        ),
        (
            "3b541372d7714e7e597df9d5187241ebf6489d39d5d550273310292b30b9b23a",
            "c8aeabcec41c889419e4c593774909e6e886cc0023d96a6ab0ab83e60c7a8442",
        ),
        (
            "2c433fa755fb0e102d89209027fd45d6e175f1579044f91328263cc932d1a55f",
            "a6a61a660a62cdf2e98c7209d0455aa1036f0331ba9bb5c21efdf11d5d29b1af",
        ),
        (
            "413a5f1d15404b5a37fae56cc8dc2beb45813fd03dcce6f0062dead4d8669a41",
            "ac6131e541486cc98e1f3be34b2de6de78aaa3cb7f79baffb8c3b13b3fb8588a",
        ),
        (
            "fd208f33b6ba1dfdc60278b4813912053858c55d03622cabb648678b3765dbe9",
            "2ce1fa5a4a373e0eb7be9342528c73948542431442d5893e53a12e3e5f7f83ff",
        ),
        (
            "ce216c2d7220c649a21accd6c7b209d80dd8a5ca3ef7194c1e44fed88997e38f",
            "1528e64905aa551df0d397ad24fa60707757e0a9a6315573dd918e303186eb59",
        ),
        (
            "83a4e78f587734ba0497c09aa1028d7e5f80104a4d2b63ee98fa96f0ecc5adfe",
            "08d75f22ad60ab308b7031937d36572d36a9f5234a13878616f245b2bca6fab1",
        ),
        (
            "81e7a68027a35910a7bf4caad044a48cd1d2bfc13ba8b96d2e614e4a626674a3",
            "136f865123c5682f8168d1fcab8a01c921366b82260434577366b20857c1462b",
        ),
        (
            "8778e42b06444bff9eabe330b52a3ba7ec34e68bcb7f680f37fd4ce8ba6fff0e",
            "86d92e35a88aa4c1804a61e1c910cd3d6a6f1b3507525a28a2ed601cb50d97e9",
        ),
        (
            "c143aaf2aa74c9a5361f7fbd673f5bbdcf4a9b32e72e72182d734a855715c9be",
            "e979ae5f21324c0b5ea83eec40001735c9a5d103c9688bc5dccf4e4c0397179a",
        ),
        (
            "2470accc25e6b3765c726af84d49eaa9900cd9189e08f98b4eeca77f3c2b7dca",
            "d9bbbe9796cd52b90338e34b6119ac8859b19db0b585a18e8e9e9eb886020736",
        ),
        (
            "7c9a71b8fad29dcb82806e6f8f75531dec6b85c11bbc9b1df4e20482acb6635f",
            "2d697559fdfa1e0f9b83adb96141a093e01c10dbe9a0fa89d456feff9d5c4ed4",
        ),
        (
            "2cb6b0e4b4d35c60a1c9469b0869afd1ee1ddfb4e64c5d102af2cd40ebe5f85f",
            "9f1deb269f1207c413d316d9e9b1c9425e4be40b8802626e1ce41d5d18d7225f",
        ),
        (
            "af5e4f0615ec8125d152cab5cd39d8c230c1c3c5f2ef4c9558ffb6bbea773718",
            "0f1d34ec9b7353db7f174a4532d9273666c821e8da5cb25deaa78dbd87d8c243",
        ),
        (
            "9a671500a67e36ead60a3a62def485de257b21d88378e44fd6a63bb1ef059611",
            "5b9e741c1468814d1436ace287dafae137c2595b16b91a6b55f457873fd497f1",
        ),
        (
            "7578c7cf5d4f0b7948719a5d0eae3775b9c4d8f0da2d27b814c9bf1cdc14e2e6",
            "a04d1e77b63195564397cbd9dbfbc5cb0b06f7fd47243f6390da6052ff449865",
        ),
        (
            "f108f82c751234eb5fd4bf4ad8913f6cf55d4de104bb663f5cdd72dca15ad4b7",
            "bd460e790cf42d032e26d35c4f5a2d0338ce5c797a4d50b017a11361d6d34389",
        ),
        (
            "d16f14655974fd428695ae82272fa069705e2c1f17d8dcaabf3a88e32a4bcb4f",
            "21ecc18806f668ceab88a634570d4bbd62949a9baac9bddf1e15e554ccd00796",
        ),
        (
            "c2282cf14268ecd645d398aec943d28359811b82ac100e4384df74b83154a678",
            "39e609b35d8d1d954984f4c602279c05a0886f9de4d87247b9cfb3bd14f5783d",
        ),
        (
            "a57b9fd390a0aec2d8adfcd0569f8da345744578827a10e5a7239d3dd2c78db4",
            "c86ecfd883c69ef7328207276369ac56edbea6e364db411e245b1b25e8bc1723",
        ),
        (
            "af844f0c18ac0df73d2f622f19887c5d6d6ef138347a883fc30a94231c95a35a",
            "8bfb20e6c1b735edd73fa373afa71d564af6a7cb64c3aa7c599ea27a17e2802c",
        ),
        (
            "8e5a71f24af05bb0ec0ddf85cdfe234b0cd71af88181bfb1f7f7c5ad9553784a",
            "a8d3eb9adb9b7f590fac93a4721f2cd9bd8f69dc8357abc8073a25adcefdd070",
        ),
        (
            "49ccf4b616a2cf180617210b46bac04390ea1707ffa39bd7d45a659dc774775a",
            "978cf72443a178316ffd762014193a0abf1d349fb8a523c07a3aea87435a0712",
        ),
        (
            "811c85d520fb2f615643365b27d13e5098e5b6943d4846c02bfdea1f14f0a5e8",
            "347cff787b80bb9982c3117e1198fc2bb1c4ffa22502f480dfffb1207446c605",
        ),
        (
            "7ca4af00e3dd2e9861bca967da5302aafd4f968db7a0a44cc8acb6b322dde22a",
            "bdf6cd12033ca0fa956f4f0faa5d8d9f53e92367924131f42777c073ef32eaf4",
        ),
        (
            "8d16c3de77641314cf5fd715f67ef0d946d1ea71b720ad03cf4498021ffaa880",
            "8bfe674ba37275c1ef5636dc33e254605af7cb4d532770f3629582a8f8d2c266",
        ),
        (
            "2ecb15e52eff9f3505a960750ef82ecfce6abca09913fc4a9c0c8dd2c9851a55",
            "dfdfcae3cda997b6fbde482739f52ac21121c0eb6447eea0dc116c1c4eb83a62",
        ),
        (
            "c9c0bba4c48a65b5dc789577740d96a08c9445d9d5ec6ada28b7564269dccca6",
            "0a6f3f6215675dddb33847655a79895f99bff57c6efed508e2812fbb65e07519",
        ),
        (
            "50abd99cc8a78e6f55c2c2a8609d17958cc5d997b70840453d142b25723caae0",
            "40be1a34deefb0e416fddfb24a9771a34ad277ef3563982c6bc4d1fce44c1221",
        ),
        (
            "cd166578bb11d91010498e47813ddf128bbe89b8bbaa162649074de981ed1fd0",
            "13258385b6e43b47a6163d32416e49a5c7262ac3c26f32e76807d72ad1ff07bf",
        ),
        (
            "538b9cf00f6432983492673cce1c7622fb5f12b40ed9fbd26a1c8f90267c3896",
            "9fab8180211041405058942c888111adb095ae1f63a7f3b2bc9ac82b4c7b0aa6",
        ),
        (
            "a0fed802e9c2b89815e869c279b2957403f1413bbbc6ba07703cc7b49d0d500a",
            "08e9903dbbd2c84def1dd2127c11648deb717ab086b374bebbe4af4d3f4fc4bb",
        ),
        # 088G0492.
        (
            "7bdf78898dec2a812bbce28c943d425f077b4e1ac000ebf30ff64b712331b78e",
            "de01be28a2015d34bc55c1cff551be8f70ddae1f5b250d6a708df8abbfb58e35",
        ),
        (
            "815d9af10f623870575bcd7e8d03f91f9a53c04be49961fc6c703620a513dab6",
            "43ac0d5167960e3097de3bb454f8478ba6b5040ecfb35d7bfa16e70bcf53d0c1",
        ),
        (
            "d62804a3b6e23ec3a82dbe7c93f044b04080990a3028ee6a0f2b02c911f9a93d",
            "4f6e8416f1a8d5822701331474ae605fbcb6968a33429d13fdad0096d7fac05f",
        ),
        (
            "3fe7d26eea3a343c7a0f8e66b9f24211e52620409f086b67739f85fe2de30234",
            "7a001fdfa72ab957076149c86f9a4312067581abf8fe6e31b4454baaee0534f1",
        ),
        (
            "6debe6d339ff891c85bd40f1e61b74510e3f911a0de5a7d63b15c14ed078e201",
            "63f1192d8a2dc7287ca0f458c9783dd5ad2a8ec4d37f9dd67762ec6bd495ee74",
        ),
        (
            "73a96ea563c930b87e1db351d961888254d0423bd45cb625b42870bf17458d16",
            "fe1cb3b8d548ad9a728a1d05a4b5491f0a3afe610ff8cd19a7c691eb6e6c3e61",
        ),
        (
            "94aa160beadf3408d5cab0a9e66cd494b5c29efa10aa831df4345ac5506d63c4",
            "a7fd900efdc9ab9620bfbe2e9389853565d82764178ad2705adc065dcf8b2f87",
        ),
        (
            "d0795e752101f2047e4df3a98e652779e0f09b0f99af2cbd78d89c89657f6ec3",
            "040e762873e95e26d5184745459eab39ec940f113ad70a382770c4a39df447fd",
        ),
        (
            "12c8f459811e2bec916d7e56e6e036336ac95aefdba9c43b8ed402a5db77f4fc",
            "3d7e8166d30b24579dbb82fc3be5203cf3f1930943793f71740b6aa40b865a18",
        ),
        (
            "ab88da02dd7534f2ef66a6fb08f616ee8c33b69aa14602a1a59272539b174a29",
            "401845729fbdbacd057f951a4e6d2d438ef32510fd6c310830ad28e494b40fec",
        ),
        (
            "d5ca12116dd596b4294ae9ba23eeebb4047d58ddba421c06e666ea9eda8df3c8",
            "5ba619fe1b69dbce472e5298b524993d12469ce7de34bc1fdc52d58656b4d603",
        ),
        (
            "f5aa72bbec67280803012e9f33e2838c9e688d2582e1bcd6a8cf2673fc954086",
            "5338cc42de682be1c368a373910073854d2d46dc2fc31eea9d13015ab8af7cbb",
        ),
        (
            "fb58a8d85dcbace831a4f841a85d16489f01c13a53b7488967779788d3fc6152",
            "e2e8a5f39f9988336981ffdae09fe53ce693cc3654be8494ddeb3476eb4e8b37",
        ),
        (
            "65e19551b9790364c37a75fb98eca220fc4e9e3bbdef0666a417aa2c15ffd2e5",
            "59e07a09912eecfbf3676a010d44fef210acccbb3f6d8b0ffb317a2e1f14fd4a",
        ),
        (
            "64c08bd60ee3da057b0e8d05e1be912470d9c5093d4f5d2a7e5a48f82b89d334",
            "a9d807783a03bf751b77d93a587dedc5f3d1cfa86ba3cd62f10b59fafd7731d4",
        ),
        (
            "bf826ec75b40c29859baf55eb211c5ea5e781adecdb6b8172be1f84d064dd164",
            "c7bd905be45665559d5c8ea4afaa65d407f05a4512e1728e86cced02f373e3d8",
        ),
        (
            "8f181a3185d8d286f6341c9843d8d9ac18cb77d373c6aa1cfa4423e768b5bc42",
            "95b2f0b170d99a95e0e58675bba1a6bcb4e09efdac41a3f9d4b5105c134f7181",
        ),
        (
            "9e9efbb2b337129d39f0fa89ebcccc5a04508976d0b23d551b1076f1114f487f",
            "e2c5a6854454124f0f505c2cabee14fc83747933cd7ca1b882d4c8cccc87e411",
        ),
        (
            "abc4e85494964c49b22fb11b03698c43af5d39c8fdbd6c090ceb1a61eac01b37",
            "6aaf5b89db18a235fc2c4b91ab5a8366df147b6d5fcd463262b167fa9bbaef9a",
        ),
        (
            "d99f4598e5e1147ffef56db4fd3b7b61cc362c3a782cadd888973f1e34886f90",
            "5b3920fe3a7eecd585fc787667026c3c1ac35b9bb7e1541bd1aa3087c996e049",
        ),
        (
            "c0f1734940987daf8281db08bd850b4963107fac0d24b75f556505915fdc8396",
            "eed293c854bc187341e5de67aa91feb12ae35a729de06d2d9e6f58bffd00b205",
        ),
        (
            "edc77a3cac85dee170e28f7ca8316eb9e04b3a80331aabe78f23b7ac0a2028ff",
            "bc1e71785bff49f9549191e8d31cb829e56c93490ef9edaea581bb1e292540bf",
        ),
        (
            "34a10715770d0d82e29aabfd97788d8e12042220c93d3e4dde74e481ba9bcb8d",
            "cd6cd336e1206e936a484d54bb7488a6b889f52c654a0988d33ae3f2d473a8dd",
        ),
        (
            "96029b5e4285f07bf8a98cb209c182645e3a4563875facb9f1a58160ceaad79b",
            "e52ffcd5003e70f3825381ab903fc18b9d3d9b8817bd9453a09a0ac02b4f7a0d",
        ),
        (
            "cc8b662867fb031e5bb91cc2887f93c2ac209974190d3d165582211c0fc79256",
            "501bb5d7eefcc8c1bfc81084fbe92bf609513e6638ec87bc4c6f57fd2fa846ee",
        ),
        (
            "44c87629e6c20ea2cb18023ccbe2ecee7e6f549aa909e51b77d31acf372c1284",
            "47b6f5aa006c96307da04e763096848de60130612307cb22d820c25382c32157",
        ),
        (
            "9ebe37107974ba77c0f045dbba956728a5f52160f6e132554db7f996c8ccebff",
            "3fd3ef0db4c9b9edaf9aa11890e397198f0185b04facc17f16c7dc23e590fd70",
        ),
        (
            "798f78e9a8f4e1e2bf5fbaa34379b2ad84fa72b94fb47ce4c3a3188e458cdec7",
            "eef6a5579b1c8aee49c2ec5bc3debedd498b16e0eb93020d4ebed671a2749166",
        ),
        (
            "da48e50687d79e992bb7a81910af3d7dcdaef26b7797186b8f47f4ce69b66ceb",
            "d5051700de1efa04e3ae283e43ba9472f25f6229ffcf7ef6c330124bab723d14",
        ),
        (
            "c64cbb4fe0226cb376d8ac368de6cbadae6360a9d838c70bed964616edbfb5be",
            "3d21bd702c75483d4ce40a7ba0bf5f1b94715a2e4d6cd09a56d20266846bc8fa",
        ),
        (
            "0129cb7ea3cba1ca154cad2e66edf962df5538cc804c579a2fb58ed38f256d98",
            "e17b0be7fd5ac5e4ea601b42bea55317ad06c0e07b890086f8a8dcca59b89c82",
        ),
        # 092G0306.
        (
            "0b2d9f993c56680e6eb36fbacbdec2e1a788777cd4b78eb940c99c1f7e868daf",
            "5772e59f158d53e58bdd67fda13520c859087ae173987a3a821738fcb4bea28a",
            "bacf29302e1f566761da981436e684decacb95b396ab7eed26e0c439e6368bd2",
        ),
        (
            "c66b2e5eb2ff05d6d6acfb9e5de348270daf49eddcc32dddbf4c03103f4a8632",
            "1c51b1b5f30d0ece752a1e0c6557a8a2588070c825d7d4263eaa4ccd4b065d99",
            "74e3081906b51d15645adda3edc1658a7e1376667aad39fe21ef28262632cd47",
        ),
        (
            "c9002beb98e728411d191b1fd711db6c29ebb0269a2ad174b694dbf3c10b427a",
            "44720882ecd5ac3eae375b26e5b92856000ca60b2a4a89e4f42cf66c73180d3a",
            "c426f11fd746b76564df0e8c06161db2e30811bf564f2883e71f8e3206ccd3a1",
        ),
        (
            "dad70d3670cb612685eca4b3c8825cf760824771b18df2bb976e6d5da47f6a22",
            "2f5c45ca5e299ab3bd4015120b61f788188f8c2522a9a47dde6d67ff2a43d059",
            "babad161f62e0879594b3890a1b956cec2062ab47e5f304dff1f7001dc299874",
        ),
        (
            "74c6584b19261f7b6160008cc97fd82a61c76bcafc56f6e71ed53e2910f2a028",
            "56bb614591b2be0ec778ee3e4a9321e4665cc17d0da343d273cb87492bb07bd5",
            "a708f0d7a4d1d6e585557240ee304c44fe602821b83aa0cb6e1d862d0bad855f",
        ),
        (
            "0775625f94b4c35e3a8aeccd23e4ad9aa78b4b7144b95d470b049133ae398856",
            "74705908a3a1527ed448489a0abd5322346792eb435e6ec091a42243956a0985",
            "83b5d704d6e69f1ae9513e12263eac8eecede652e84e0828fd66a6fe64ce4a79",
        ),
        (
            "3197d965b3dccbe8d7b595dd26ede595296d6d959e7c869a9a99a9e70583b684",
            "1c4113c8b95e53460230d24bea7dc0918af92347a45dd110cc7605735285bdef",
            "670d887c6df13a1b24f2ed73cc6266ec093e93156eaec4b422a1ec816cc1f738",
        ),
        (
            "778e0546eec3fc5259b0010112949d8aac0bc2c28ecbfafda20c644ebdbec31d",
            "37c6a0186ce79d61becc176821a94237968613add9f52f0ce6f81096b42312e2",
            "e72c73c8d9d4e4042abafe362d22ebc4359ed0c4a7a3abc95ecf067f9aa45f02",
        ),
        (
            "3c285a0dcd9cc301a6698fba1f4072770061b36028103114965bba0aa2ceb4b4",
            "1a17e06efe0f125f5e07ed8986b76ac6288407250928b342fee3ce09a8bc7f11",
            "9a290b4a8da9b9d9d4f19b642441a2f424b427430bcb4766cc9b27bf8269cdfb",
        ),
        (
            "4633523f7df7be934c45302aba074f809442569ea694741d63e58a9ded856cea",
            "48767063e6552f890d1f2d67994e52a43751ae974ccb8dd4298d180fa85a4e5a",
            "ae56b00a5f0d07796328a20f070066d83412838cda568f1b22f57e18bb698197",
        ),
        (
            "6704d31e431de1d69eea9dc4bef7a27a8451610ad135cca98a0c3562188bc6d3",
            "403ce9e9bbe80dcad02a740e6599678f87451eb528ab16f6bc5d5da3901b007e",
            "5fb491ae3c86cafc7d2b80221fadc026c3bc167051db1b9e60017f3c997f7c1f",
        ),
        (
            "e20c285f2dd21f7c1a8987458081cf0daabac1a34c028ea762466af64fbcf9cc",
            "b6f571f072d6f268fbf755b48cd3e81f0bb282273f457a9f434a82be4010374b",
            "f309bf80bc3ed34c02d63db4de18111bcc0ac149b797da848ee43987246ca024",
        ),
        (
            "07eee7099a7aac72d77791d85c2cb2c4315b76fe9e4a2086f5dcbf6675c78fbb",
            "567467adf47813b85f0ee434e07c07db1a81236bf9ead24eebee95865d0071dc",
            "fda165860ccf3dad232b9633b2356a324a1f28ecaf251b99c3eada5bffa08fb2",
        ),
        (
            "cf357b4e188fe04de8ca9cdfb5d16a326a15b85cbb665a70787731a82b7410d5",
            "ad351da5b1bbe2ce811b6b1316b8595c223e24fed23558caff845a5368b9fbeb",
            "d9af1d9495579fba38d8e275bd7280cf83f86072ab26c1b1cb06aac3713892e4",
        ),
        (
            "fd5a4f80ab4150a7f012be423e340ce7fee5b5d1f621feb216a6540e73ae095f",
            "24ba93f6fd154d4ff100de977b132ccd3ca5ea0c5bf0176cc5c10ad72dc4a32e",
            "ddd9df9b36391deeb429a0b992ececb46001532368f677337accb1ddf18192b8",
        ),
        (
            "4545b26f01d914f693cf99f3aa6f0f4deaca10194eb7310119ab645c185f9bfa",
            "40144839ec63048350d2850d1dc172d44f6c5a9089b650cdf2c34e78cdf73956",
            "a321a4279b7499369e3b07ccf3d7d60abc09bea357ed04c8b2dbeb7d394fb2f1",
        ),
        (
            "8e95bdb7422fa7e922831bd7fe6da2eb996a9832176d7c735b37c23ff23d9c9d",
            "e795aefb7fc651fc89f5dfed9ec0ce66bbd05f41b42de380876ff04d89ed8a47",
            "ecaff3c9fb290c157fb25ff016a88fc7d11e827999506ee08732bc588f7317b6",
        ),
        (
            "ec68c69934c2f415f38a932707f36c988bc82ae38b90024fbd52c8515005e6db",
            "a86aa8771d07ac4e0b2ab33d97fc4844b35d16c15147c0ef0d71d9b82479ff95",
            "adc6606beab9655dbeebae844c886fe17e11890a65774fc8a0c548b9d443c8af",
        ),
        (
            "03e711ee22317a5051e9b75ca17f9b141c5bf7589bd306c217bae0d556cc1d50",
            "79c9a72185e2c65c23d77c604512e8edac2e629e4123f127220c2b8149fbf9a8",
            "c90459740c7e8c427ca7b0f9a95ab36ba1ba33f1e9f93ceec23a5b509dc5575a",
        ),
        (
            "f48a1ee6e9a7ac192288ee3a277a807d8659eb100e57bef7ca479369f68bc0fb",
            "dbec00115ad8f191fd96fae178a88727b4c07c17812b4aabbf95c6d97358867a",
            "e79f9fbad0ca7ce1a8645458c7eb02dbb8b342e1594235bb9326286013589085",
        ),
        (
            "d26ab4f9f3fcc7808fa2c2dc9c2aec944fbbc26f4641bf934bd6f58af26831e6",
            "515a3e49105841e2a1cfb2cbb7751278e70b7230c07ae26ee387df21b6ec6d70",
            "bf4139cfa934c14f10505175c82a54f9fa0d3e26659899ec62afaaa61b0bd96e",
        ),
        (
            "b6980f1905fd4201e2d25d670bd02d015e09bcd907a892404984a7fa4e911187",
            "57107d0e25e20bfa40c15aa90ecff8596b437cde047165a697d298eaf1c8e15a",
            "5ac5fa8d5ac141264fb8217b747a6479a8a02d33cfa0959ed1b07d8fcea64c61",
        ),
        (
            "38b4a8db9107a7a2662897c5693773ba3dfa75e95b91bf2f659a3600fd6fd42c",
            "74147eff1db0da9e826577f1e2aec18a436d14f2a3fb84750f4041ed5a38451e",
            "e123095e7c0d52031bd9cc912e6d98a8d685c1efaef926dd40e5cd1606342fae",
        ),
        (
            "2d813618c9475fc6311b5ed8bda7517bb96b7090dbaab1e92c01438e4ca730a8",
            "4e50a7b8c74cc5afbfdbba0cfae4a275bdb7a5c4d91df919a6298ccfa5d04244",
            "cea08e857c52edc9daf5a02b00d1db67048cd05ce6ac4d8f788f9e77a95d4d60",
        ),
        (
            "b466666dd952f9c1cbbdd28e103507217be4e6fbe6f011d0805b8f8a4bd39d7e",
            "060249873b3a25b2a237cedf024b778d4b6d09aed809d71e977a822679e099af",
            "366e36cc557fe6e67c6f9166f6ec8a4c59b3cb0103ddc71056a2720ba43e08ca",
        ),
        (
            "6c7614644befacd1a83aabecdb905ff423f2e99cb7c2dfaf825f9b3530a1fea8",
            "35c113632dd32828764b963f102272793227308539938a149dae9b9895c9a6c1",
            "42053ca1a5c509816cc2e067c35c03414fc2829a247f6b8c4a81f1cb82734d12",
        ),
        (
            "fff51a193f74ae5cba527d85b91c740388089e7cc22a0f720ac0174862699793",
            "687f79d2c7214058505970c311888e082f8cdc49689753d3e9f9051165602eb6",
            "f5c335129dd9ab49376cce70a5edb5b382a06d901d195de90dd306fe74ce8502",
        ),
        (
            "9d0e6eff04c2e09be292df2c65ff06d2938d18c3a4ae43877ba68d1f62d2879c",
            "7648694183ed9643e8b5a67f59857c26901305f7db31ef59f5c1c596d68e3d34",
            "c45a6db68b220b4f6d2e754c2df31b329439d33c3527b9da9b60b07b6817f5d7",
        ),
        (
            "958d8e53f9b7931eff9ae1f5ab23cbfebdcf0c08cfb637116024860668ef1e2d",
            "543c84256c187b79d3b24f408a5f360b0f87cc3395e7c9e9bce6236bb60738bc",
            "8941c5484f35477fc0c661a69fbe7008598fdde0ffa47cb5070824daec2bd522",
        ),
        (
            "4dbdae9f9b25e2a2741f203a3c14d709bf43154394655b97e7c0d77b558a1ef7",
            "0a642a2c7bcfea61cb7d9e6b9e1f1d8c103cf69348872cfc7ce9d322a92d8326",
            "ea0393b8127f513352ab97fee3c9cd6d5804f53767514fffdb45176808cb07d7",
        ),
        (
            "fab157b81d97ee8cfab2657a3b8bd9072347bf0a6f4e00ab2518f9dd03436066",
            "8c8f8241eee95e1e9694bab9c15f51344239a2bc36eb6e18dad38d6a8efa25fd",
            "95be47ce6e2a54dc0be1ce5cb48789d119eb85b1bbed7144aae7e7047b0eb8d6",
        ),
        (
            "6b1e306de027b543cffe7d39330b598f5f5e8f9cd62e6847421af505039dc1d8",
            "0a8f1ae2b007bfc571844d269d54286a4bc117caca8517179a3a8a33bb0fa251",
            "649534050e90e9cd714ba77781614b364692de22becb9f8dea033520bf0ea6f2",
        ),
        (
            "86a66f8632823cf93f4dc4475ae0ec6eab5c4071850256dc7bab353d848f2130",
            "b6a8f9240f742a7572340a3fea61e32bd926b6a6f50906df96ed2898144f0dbe",
            "ffedf91fc140cae1882cd29958b899cc365cebac84dbca6bb00e9ed5d31e532d",
        ),
        (
            "968000bca83ab06b8bf720991b9c914d673672c199991839eb9d8c6f94290b3f",
            "0a0aebde1c4b920fc0184c55e192ccf37364ce9cb4c00aea083ac4b5ed17ab46",
            "da853589f11c09b3c3f020d7b0544d4422a069879f8f9d2f0c3f5bbd0b788cc9",
        ),
        (
            "b86e45d16ccaa7155c85d8b84b13e0f4dddeeb54aa5417dd271ffbd1b65815a7",
            "3e57ab0b0b352009e23183f311be69045e5ddf6feb2c6ca6d69d8365a4157df6",
            "e0035ba8ca874801f23a4f43c4d318afe0bef1c93e5d101ef26c49576cd431cd",
        ),
        (
            "fb11e7fc531a9704942be89fcf7f22a68cb8a47566e6b8824698ae1da38bf9ed",
            "100e5074f524f05697833384c08083563c71d99644dcde4f33b1071c42978e6a",
            "7c518a31a6daf1f038241c7c9a4b64f5e00e68a2b44bb2ae8b5586f78f83657e",
        ),
        (
            "0ac67951bb78e589657e068a189b60cb68beb6460e8407de5c406fc53348a808",
            "9f6c4f08191c4f7fcd9e06b626e038d1e61030aa052fd6a9f75954255d6a3e59",
            "b268c3f9dc5a2706ac2990c25de6210d7445699e767b824045e5edc587ab1512",
        ),
        (
            "e868836ba30e7d4224ee548a87f218ac68e2c54dd31423fc862c9803dd8051ae",
            "4153ad8ff0244622195920a01a20ca7e777f0461f8957fc60da8a7b360678cd8",
            "b91bf06891010189a196113abcb886d4bfe2698a0e6fcb1654bd723fee996fd8",
        ),
        (
            "34efc5c248f3b2456f6d97d21b79d3e5ccac4f426762d0c18d43ca0ec2929cc0",
            "0eb205b2fc6a7c8384d4b35fe67622c97f2822452743ae76540ea8bed4b00601",
            "7de21df10b55c6d88d59228e265502ab7d24272533195bb2237f8699961b9b39",
        ),
        (
            "a215a058a08970bd71be41eb35305875b4395e39b8ee0062a27c7846edb3025d",
            "2c0f9b450b61755e21c20985eb93b42d3f01c39e3f59b140846fa0a6b5cb791c",
            "2c54ee955666e77ea246f6c3ce5bf7af43cda72a5a2e15884f046763ed219a7a",
        ),
        (
            "99dceb5393175e2e740e680bdd4e9b5817f1a82f5a28cd12c7b9cd104bdc1613",
            "250f41a2be1aa86304fce6dde6ac8643993f44f2569fa879d2a27da88828b1bb",
            "359a48e455be9f830d7a38849782abab4d53780f2c47f62ea047ce23edd608c9",
        ),
        (
            "454c1fc74a51a02a8dc035d90ff1c2eaaca6a0a2e1660936307af7f06c4677fa",
            "c2a77df4b2601df8efb9e68c285d5519431ef6abe7b16dc4b943452d2916f3b4",
            "d7d81d3754a4f566f187a61f1c9303c312d143d003ab2575e28353593ac5b9c6",
        ),
        (
            "e5d8157c5480e4af99bcf812c0d167e045cb4e931fedc16e3eeeb9f15e9f7ad6",
            "4d30f2e2fe95b8a7568d2eb4e965ea9d91172db996f266e1b7452e4ce7dab565",
            "9ef6bde7d803108e5d936f15a9cd54808074c046ced425b2b028b0d0b4aebf6c",
        ),
        (
            "270a7f0d7fd8ea7a2a60e5993c47f1df3b369f355edb2e6a0fa57b7518b63a77",
            "3590af9572a2306926385076135815a37d8ed6c563527746f78d440500c67cc1",
            "99b2495b91b4c72120e8f659980be4f3d5021f546466cb513b98094b6c9563c3",
        ),
        (
            "d87fd6123d618f064a1141645c7e8d82c32c1ab807cb669016f7bffe6a89beb0",
            "342ca47a926851381102ef3fc392eaea2bc5023f171cce0b2034755e2097bc4a",
            "4cba661570fae6c966909bbc8e2a265f73316584ca05974013f2b8353c291899",
        ),
        (
            "c564489a990443841aaef0955ee2c7f18fe72b92d9abc14e5c3412424d25b3f5",
            "1e3d5c35921f68157ae51ca2a14ce71e493f6cdccde057f228b7f45cb768c205",
            "344d4f75f4c8e23d50a18a8417e60425c021fea39c1f143faf5175567f578414",
        ),
        (
            "b85155b798ff5f4e7c3026b1ac1b9279396ad254a3a53f313d692617167946fb",
            "c41cb9b9403af7943432d337d532cff5b3b8a52d61a9a624f482b65f1bc6b30d",
            "f89368f52fb280b63ba2b139fbed9549a7889500a1a3b3dd52964a7b09ada9c0",
        ),
        (
            "6f28769620d27278974e97843eaa8a8687fb8a82a1dc52d5646a85c1e9827cf7",
            "8a3f35e8550cdfbac35fa5ea6c7d236e6f7f2625105eafb9a5aeea714f3898c4",
            "969f0aa52cf5e6cd127ec13c17611df5dea45b3bd83c79a3e7044e24683d6684",
        ),
        (
            "b5d5233dc23b26bbcf014a951350f94104acd3772a0ccdae2bfe6a32f465a3de",
            "3b31d3855f91c1665b531c5e4e6f3e49d280c3ef4f6eca0d341c2773e92292a3",
            "a604511e95934a85dd643c1ca030c8a36f46e2cc8c2980cdc25a8dee0e9f5ef5",
        ),
        (
            "205e5e10d42d7761c5d8c28cb06d7f50b7b2990849de211f8a56ad3b110cb6ec",
            "11217d1c4eae82733bce33b3601624cd80d522be0b5fe18ef09c0ff494cfb16c",
            "a5b21a83192926178b7fd58800d4a7a56f4ae3c2d512d9112cfa1d93bb5a4619",
        ),
        (
            "5b06ea2501f23946cafe83fabb535ab5651f5840d34c35e693944ffc0d659237",
            "ace05e159d0c8cbf7d60b640e5e403d6bd0ac7436be945c2ef030ab1c3fde8af",
            "c1a1eb4027a41c29231aed0b3e0601ad3f75bc5238a6bf35abe329e402b58db3",
        ),
        (
            "37f07243807b6224e75ba0c22e48e773ce6db08dcccf67571846b37c78007408",
            "09db9644c5048cf7cb2751e19feea49b5d2a29761733d9de05600f51efe5c7b6",
            "484990da5314ed274340043d60e5db21c334bb5998d6ce038f27d06ac7c22cfc",
        ),
        (
            "5128104d98a6c7c22b06efdf3d13b8168db561cbc1d615d9eea7c872fe7893e3",
            "059f7b70b6d5d43d6f2521ab1bd5fc746e13c6b5a30484c94b0e9d187b7fb8ee",
            "3750873886f32eef9cc891930f6fcc64f5d1e501a0e861bd16fd9ce750edd2fa",
        ),
        (
            "184f1ce3206c878264dd6997212d4c86497b0c4f2ac6634048ac631e7d842d64",
            "86ac69d577226cf640a3ca02709cf376c47915438b3d15c551c6ef60d9884e58",
            "9ab22a5ac0e209d0767d7263491a1d508e872a5ff5d940ee28a0b2695b2aeac2",
        ),
        (
            "1378d518e95bd1af6a8e8a0ee3a29f42abcd7371bbb119a7a1283d511fa08b1b",
            "17c72c6286accc534045b4f6e8c8227a6816975d5275c0ab3dc0e8c2f764e3e5",
            "a69459b447f37322c14f3271e064c0db7949dd82674d79380e3637050b8d3862",
        ),
        (
            "39ed034f344650f75082bf38f9a0522f231ada09959237f7a7b65835162fb44d",
            "63baadc758d1e307db4ef4095464802e8c2ff7a17965a8aa5206d1323e2454c0",
            "ea21af03ae15b790a27fbfc746fead875d64991cd7899f7ed69d6dc8c7f99a03",
        ),
        (
            "09eb0de4b6c318f7717892c9eb23c51131d05f5a023944d782d9eb1630e70e30",
            "04bdcd96672635947fa62d7e37cd9f8f449f368de01869692cee3562152a63f2",
            "db7fb8f7fe0f6ca7cc36ffcec8c7fd8371832eea71af11ac97577bc0081dcd89",
        ),
        (
            "82767f970c176b164112b127525d40094a5a6aeeeca614bc14f90dc6f24f302f",
            "09848a92376d88d38afe3dff9fac2e69ec7cb18d48c4a8a68a62e572336d164c",
            "a1c9da4272c7ed3666502b38e79eacf5ab0aa1eb031ea0c4c3db69218f345518",
        ),
        (
            "556b676c69cc085c295469f415ff0c6b32a70892375c4e1e9fc514e51585c3cd",
            "0fa684fbf23248b379554d0363145a27eaa785a207c199513f21d06d93a2db27",
            "654e53b9cb6913de6308ecc246c0dcdb2d8eb194238c4f7caab4bab947dd9e57",
        ),
        (
            "d4653ff0556577a6d8704a87a02e96c661265b500d39625d95bfa3768a53a569",
            "267db1559a0244c6237896464ed801fd3700513b21c7cd30ecb12a7a9043f604",
            "d9592132f4ddf6c80fe7f73964ecb5167d15b09e95b0165fc9bc51192941075d",
        ),
        (
            "1915d6fb87733ac7c3d4044bacece23308f2c2a7b0fa036485d239d781310718",
            "ad0eb0b6c258e847e5c6432c15cbbc0d3cfdc75ca805307aab1a941c2e72fb5c",
            "b80654d14840065359aed5f53575da52b6d69a1038331b27329bfc475f2fef53",
        ),
        (
            "4b4f0a6dd53ab62543675ba755019eef978a737b05a7085ea8a8c76782a62fba",
            "b768d33ebe3f2ec3017185a151945f72cf99a8ddbb6eb3a6f44c5bb9e185072f",
            "d4c88e3fd068001cbabae4eedc4d0846311181c74df6d16451b2f953999b39b3",
        ),
        (
            "bf70764afd63e9788aac869b542fc66cba3a8f2dc834ac24963c63d88f1ebd40",
            "3fffd36d08a4bbccf057a2206e4f197ae204581e3ceba7845bdbf30f181cbd2f",
            "40f021381d9b2fdbf850857cc11959549b46b4106bb0eca656cc59c5f64489b9",
        ),
        (
            "60c5fb6bf07eeb084306f91e3ccca36f86ea41608be66a6db357af27710073d7",
            "4bf495434993759df43299d9f33228ed9962080c8217b3165b5913a6cd18bcd2",
            "6936380bf22e06d64f0235de5c9a6d451f20f9a647e7e4377d7cbe1ff14a771a",
        ),
        (
            "feee555c90eddb3a7d6181dd9f865a1502a8f5ac07fd1ce521409be82fb93c9b",
            "0c224704ee417ca4b7a3c4f25a3dfd3872a115766cc019cdf42129c504863bc3",
            "e9791ab80910897b3771756a28599f8aeb848868b7769f1c021cb0807ee95a7d",
        ),
        (
            "97cecea947590a25744737cfdd3a694550a29b0847f18d5ec1532d478a42ab1d",
            "405d555eb538700ee6854ffe99ee99a899a4df1b363dfa165c6ae565b5190709",
            "9bb5a423b478c82005df9b116cf0389333540f85d8b86b22a34f634086e69035",
        ),
        (
            "58060ea31847c13b5836bc1958296ef72055c8f05dfddb7bc6e5a50b3c50eb6d",
            "2031f1297feb01a435211f66f2a112a412e4c31290ce9ab3413a49761d10d8bc",
            "f617b32c6bc3896f734ea39f85cbe09cafa1ebb2dadfb8cae689002b1a488374",
        ),
        (
            "ccb4c7e268d5f99604e215b3b0156b410b5d4d3ae1fdd6812cd08484f10a9c2f",
            "4a30e0dc2434694db5fee4e486203247ce564d007712bcd5b99fff226cdce615",
            "e351a9fa40b0a5120f1771a33668cd855c6ec7fb02cab000eb3b2ae3498ee0ae",
        ),
        (
            "ba5fb41beb0e6d9ab5cbc7c55a81da4fd372833ef511350e5fd39e4073ba052c",
            "1b59e44b52d03fbdba373c694b41b024b00d5b56702f3047dab5b5fff0207692",
            "fa5035cf3cec77149fe368937b69fd629935b012f366822eda78f60615b15136",
        ),
        (
            "91e3d8789165474eca99810d16fef9c79556031ff418b99f025ab20d5ea74f2c",
            "70ced92c5c2612bb20e08d6455d2bb7b200551ebc087227cd63d787a9e207be8",
            "edd19782f3cdf3ef48dd614ab50bcd0b2f03b7dc9e80ba73c8f8aa1fc7faea7d",
        ),
        (
            "770c3bf65bafe741510cc58dbcb374f88c27c5f158cb55047cf0bf5f55fac6a3",
            "392f3d7c793e6c18f9aaa037d505e3d95274bfa8a43b2f92b47ce1db8af87510",
            "6eecd6d9ef900689e42bfc5fcf6e426c011dfe13da21422cafa1dcd6a191b7f2",
        ),
        (
            "bfabf6f0ca0f90560b1145621b883f9b8b01293b8c3430ddab3cd9fa3608d2d5",
            "0207dbb0d08a6948adcde1212902d883c367debd67d35b2d1e5e30dda588bcb8",
            "82fcd8c28588cdefafb8fa1a4b116ed844b585ada745e87e3fdcf7b21dc5cc6e",
        ),
        (
            "e30ab8fd0ca7832492225afd3125c17479766045724d54c9dfe494205b8baf0f",
            "482a8ec357e1c8be4d2153f4147cc82a92cc370ffdcc258306b9ca0aac642065",
            "a8fc50865d70704a47eeef8635a47dc2cc52570fe20461108009e6881e43d212",
        ),
        # 092G0549.
        (
            "28ea99a4e994e18e48ad09378172bb0a00e61c017f8e89f0b2061026296b9f9c",
            "59bfac66ea70c31592887b6cdf06ac90f1355003f67e21c606093ba111a7d523",
        ),
        (
            "f1a8b269bd195084d0489192846100507a9277c1ab2a527a2aef411589daaa37",
            "30f0752fd007e908f8b901777ff8dac724fa1413c02a4ad1261ba5436aa74112",
        ),
        # 093G0006.
        (
            "d9bc0ff64a3e8236eba897a73484dd6ce54532634a07b9ba0f6191dcb70e4da4",
            "f73694d1cb38aba22c38fb9df551b6034230a12f37c10415fe1b8da8f17a8809",
        ),
    )
    for pin in pins
})

# 090G0384. Each disputed passage agrees with the dated export between
# unique identical contexts in the same anchored section.
_DIRECT_PASSAGES = "L’export AKN alla data indicata conferma ogni passaggio discordante tra contesti identici."
OVERLAP_EXCEPTIONS.update({
    pin: OverlapException(_ARCHIVE_REVIEW_EXPIRY, _DIRECT_PASSAGES, evidence_sha256=evidence)
    for evidence, *pins in (
        # 090G0384.
        (
            "06f2bf2fbcae9a8347df8a8e49907d19c5c12780461799e49daf07b49ed30513",
            "0ba1467d92ce0c20202bc3ade2f3de2296a90d94c7380a6cdbf07bd00ffec9b6",
            "54ab4b8d73bdd7b1a556b5cca8b3a81931ea3d05505f3466ab7e3cfa87589933",
        ),
        (
            "46b6e5fa8228358c5ec9a691ff81f7aa429afe069ffb57b8fad64344530659f7",
            "59484d3802bb4d028ab3530595f2c98008e12cc0d0c073801ef064582b07da62",
            "6a7e3c887b9ce70872dd7ee95812c2be5eac6912bfa3b2a43c3f15a2b2533e9c",
        ),
        (
            "394bfc6eef9f683e398cb1204b884492c2c8f0d30c70dff360e13578f95fc583",
            "6acced9af891f1024a2af1b77fbf28cb30d4820d1bd62b5d13b6fb97b28bcfad",
            "6f8b2bff1a64846cabaf2bce541c0ef4973dd327823e180e8dc508e0e5f7e136",
        ),
        (
            "00240de6179626a26055c726c1f4b1eb4d873424d9d11dc0308694b3ae9f2d71",
            "554a904c91f50280bcb20933656fd5aad5fcdf482eb16b97922a6a071dfd8305",
            "9cd80de46a422bc9d79d09c1f8c843bb587234df3234dc3fde718db11422b6ec",
        ),
        (
            "52324d6841430929cdde32c9fcc8d5149728b040e8d1c3a8648f686039772e9a",
            "4e5470ce805eb13f8b8b5c7e26d77d262c789cf51f95005cd2a4986c08253a05",
            "ea14841b1c9648fd7c141d6351f588f7cdfbf3289b191312ca28d1c9bb06a390",
        ),
        (
            "e3826dfd3ffb7cccfdff70479f395b8a42e04ad845346f1af8eee3424c067d6c",
            "b120dcf94bc0d25bccd9c3a5eab09a45f112e6f9239dd9003bf9217a691e374e",
            "db892355c13eee97dbf0b8d8e87fd42182f915615e35e408747ff2f605990eb6",
        ),
        (
            "c98710f543d2e3fd5b22b40128b9216321325450a66a00ab5f7aaaeb39ee4695",
            "8ddb8b40efe69ae325052917856e10f4c9f7dc1ccfe77bf358f0659a5a565123",
            "b7c93087f240c44f116bfb6a9445d49c8cbf4a3fc905a0fa4e4eb1fd625ee0b2",
        ),
        (
            "7e9dd97791cbf5e24b4124a24c9c67a7344db699488ec0490624f6ec1307103c",
            "1686cfeed667fce7ee9fadd96641716901f3a7ca47a03d17df49af07244b7cb2",
            "830d9b17962cdd694a6f279dd9922db45c5b2c87396c798ad1f92a6bb93394d2",
        ),
        (
            "8f9285228c5ad2cd994b74b1090797fb3ccfa7e6c8b21595663023c6726353c1",
            "d0b97d362bdd45a6a5f0f395ce80ab4ae095c2575ac95cea8bf54134417e0f42",
            "d8b580364b40ba95c6688e88a287be5c6666b8424bec032ec08c642b33584898",
        ),
        (
            "5d62c25d6765d98dea8b730bafe14c655157f390a6322464e07399950d1aca59",
            "778b4bb154fea675a59b3201691b1cbf5c26808103e0cc9729d4153f6978bbf8",
            "ddc36dcd5a067c0c045b09a90a9b98a61cb9cc0ab2875334b4c01087be696cdf",
        ),
        (
            "73995ab0b5808a15b8f7e4e88d185127d7f580293e9582f8d7e3d9e6349383b1",
            "930ec655e911c5c1ff103380843caaeaece9965c1ce8fa1b0e861e50561d313d",
            "c7fef6029be825840fd2cd58fa77399511d375231754c6fa83f1a2c756c07ce1",
        ),
        (
            "664256b7cc016cdb8789542fefbe456c607debef90b5c8cbeb3edc04688f2b05",
            "931061457e1732cc4e8ae647fde33a99ad675cd23331247d723707c9f610d26a",
            "c278e7273f8f7ce9a5de41191f42f15c2558406b1eed26ba9a901fbe41558190",
        ),
        (
            "c2193234d36ac9322698de387580743374900bde32693ab2e992f7c0cd464df9",
            "07f5995b23bcf52413cc60ebd7d4251f504c26bb5471c5e2ba0a1861b55e645f",
            "22f145c27ff55b0efd0d81c0a60650331c453b8b6aea9e88d16e7f8e1c1d87d6",
        ),
        (
            "536716a40a4f432317fbe0ff0d23c96044386870d9d8780ffca9d601822d3fee",
            "088f078447a9f32d53604b4478780e36d7bbea7167abb6f0301885ed53e3c4ed",
            "332b8cd386867f8b70abbb7e08f34f02af91bfb6a250a7ac48e340bc4933975a",
        ),
        (
            "66f07f91b97485de97075b595f77a9f41d04b548eda2a07b4adc7535da518ebe",
            "a82e5914620d27c1d0752f6aed35c92c362e97318128196f5c8937037604b11b",
            "e3427ff6fdb272d4c391c377746ac4d04a46824beeef6c980ee0e3c4d051f107",
        ),
        (
            "959158c7869429fc5342c81ba7eeeea350ff4d167b5064ee95a541fb6516fc58",
            "bc048840f5979a2c49762e9411a40c173f47ab4ddaec41377c37d57beea2ddae",
            "e4e83385155e9f7538fb7012f35850e25f6de5ff8ecade4f808a59b4edbd4182",
        ),
        (
            "f5be6a1aff87634c7e51cca10ea1d43da0b475f2d0c0b88196e4593215d60793",
            "0d75727cff2e5002b573d0b871025b85815dd1733d108475897f6a2ec076ecd6",
            "26e87034cc5ea3c7089ce01b17e1a360bef867ac9b0357dd139cf4c4a0b02465",
        ),
        (
            "b2ae07d72a88106b0d74ed3253be63a4927f8220116cfa7154ac663081ede247",
            "7c53bb221a0beaaebc503e4a59c029db17d35135231e013e45fde1a92843b3d0",
            "e5aa4a2bf466d15cc8afa2d56e7f668cbc659fc63ec6cd8d25c52a17c0997089",
        ),
        (
            "3cb896343f6469f66df16cac9088ae38a47c63b9863b09be4be745f6b06b95de",
            "9118e9a5ab65d234991d2eb5a24eb5764a722543ad9ca4b2e96e6a3ed92674a0",
            "c150f715fb86070330e239386956c62caaf7f2ec219a4a66853e254dda0079d2",
        ),
        (
            "81888e799b9d60f25e9579b74ceee4230771c3655c0306c423f85179867d169b",
            "bf75ab6ec8de75cff0f7eb62891e6d3002c1769635b8156ae6d9589afbcf56ef",
            "d28200784b6b0137f04294687c371c62be02cd8516aa0721cd02e88e4dd3ed63",
        ),
        (
            "b549bb96d15fd4703904e38c68e0096bf814f03351d90cd55cf88cbc4f7df772",
            "0b0d8252a37148cfd67b0f1878af5d4b8cbb7a43e38917bc7f1cf33d32f082fd",
            "c4fe7e61a1c130b4baa224d18df2fba81101678593e823d962ba9f5a009a5943",
        ),
        (
            "5b179df163e95c54b6de4b5ef831c56a340cc1716716710134e29cee7fe75856",
            "57b1a9a1c7e7d085d2e3de6c9feed300e231d67e49b660f99f7485634cd21a4a",
            "b7d79b48ad93bca28040cb51b01efce18c45ab27908149b696099fdc219e96fe",
        ),
        (
            "97803645b333ba5a6eca61260ba564c7e19ac3723b4ab3b52f665ee7faadb611",
            "3e4a1379e4fa8f5df92bc0d961eb373f9c74a841d6f9e9607ea1279eb3a8a245",
            "94604dee09b78e6ee9fd0e23a818558a3bd2c48cfae34d875b24e2912970fb8a",
        ),
        (
            "3db9df1321631fe092958eaf3a747521adb004f9f15b879f1b34b44d7ac3b392",
            "042d1d31313465878b8b1e2e8102bc9577bfbb88761a047694eb3ba6d63a9802",
            "f0a78d5458825df48c2284a079278a3cde7cec9898d4c9c0aef84246b9debf53",
        ),
        (
            "62d7eba73d38b3dfa2c50b971d362850a8508880fd27ad000f2dd02cc4363020",
            "19951759a3d9b69f17017811b9bee50561ac4ad2486d0a0b7e40f69968f7ae2c",
            "f1dd85393392745aaaec24dea39ab182fa4cdf8d27cfd1cc063c03f3c4d3e147",
        ),
        (
            "0d72339878d8eed43c7794c3b5c2bbd83acb0c7e80724004b191a46cdc493575",
            "73c48267901fa3ebf9e20f10a1edd8000df70780dc28b65a64987e23a514125c",
            "8d2f122a816262a86926f52c894f13595351dedb5bf8584b4c00895b0edcc7e1",
        ),
        (
            "0a9116350403c9094ca234e440f049b619ce45b9fd501f40b295ae13eadee4c4",
            "1b3ba00f8f1a5c30fb9726dd975d463beaa1c27230e41ed164491258d5358bf0",
            "d4260739a0d170c2e017482ecb38136ef42c1f8cd96e081785b4df7d63151f4e",
        ),
        (
            "018e52fc1316c6f48e957ac8c63ca232e37e873421062964989bd10e354ff248",
            "3c1cdfadf9df8fff5a3687ee2b9ab4eb9745ee40e04ec24a8f9a7bffb3303f0d",
            "ef2c18ae49e56c51ace16f33bf10c8438ff487fefa14786b787bb9d89012589a",
        ),
        (
            "52609916c39b75cfa483804bae61e90c5aa9fea0f27b090c191569441381edac",
            "797c07b85229121faf723dca4173e3194e8941c342ceb6689ba8cba855440e57",
            "a4c3316b907df3f0599ca761e60ea673dc4b77f0a322de5fc69a062be55ef304",
        ),
        (
            "c92808fb8b6794fbad2e8f076a8c65d1cb1a50d7e76d09b1158837f82babf169",
            "49abe299fb149e3844270b61c1100df0d5ebb9b8ed1adf67bf0303e0978977ba",
            "9afeab4b23bb82f879734614a80b7d05eb46dfbd6269f29613515d83981b28d3",
        ),
        (
            "c37202b702678f244f0d3861774d1e91cc1783cb4f783ce86687cd254de9ef1d",
            "de92ce76a782a5514f5e84b6a746c5197e7f2b368d806ed92754d3d9e3a344a9",
            "f4f2d7fc17bf680aa93aa95b2827c5d8e252ea80d7f16092a46bd115b67ae4a7",
        ),
        (
            "9bcfe6d1e9e7a86c7a113231f0dbd494083ed8ad93f2e17ee8437a4b46b370d4",
            "b0af333bbc4141343335b5cfef3c2de479287709b154e4622afc359264328e63",
            "f6b3c68fab95915df80b29d94a582eddf575a4c73732e890426c4ebac8d14c77",
        ),
        (
            "ba290a45e816374f60da841a1624ad55bc9103b00a37eca9f0ed00c4fe9ce549",
            "6eb776c4dc12e8b32de8e281809ee646aa4d4304923581e3907a5ac165529da7",
            "9fdb318462dab7be7e2ce2466caab8b656ef21da82ba87aa14d2647813707f1f",
        ),
        (
            "b0d73b81879d56136e641ffe5bf1402e969fdb8054c48866fde6635386c04f89",
            "9937b23ee23df800fc25f49f6cce878c01714289f3ba4200b4bf9483f18b9e19",
            "f4ef1549a8c64ba9ce16fbe68b0735231b62fbddc397da6b0f554fd18901c9ab",
        ),
    )
    for pin in pins
})

# Audited on 13 December 2026 against the pinned rows of the overlapping
# collections. For each dated edition the reason names the verified difference
# and the neighbouring version on which the two collections agree, which decides
# the rendition of the same day between the two editions.

_DPCM_008G0098 = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa DPCM mantiene il testo sostituito dal D.P.C.M. 222/2025 con una sola annotazione "
    "di modifica; la resa Regolamenti ministeriali riporta il testo in vigore.",
)

_TU_OMESSE_LETTERE = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Testi Unici omette le lettere dei commi e le note (115); la resa DPR le conserva, "
    "come la versione concorde delle due raccolte del 2 agosto 2025.",
)

_DPR_OMESSE_249 = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa DPR omette le nove annotazioni (249) del D.Lgs. 148/2026, in vigore il 12 agosto "
    "2026; la resa Testi Unici le riporta, come la versione concorde del 27 agosto 2026.",
)

_DPR_OMESSA_RESIDENZA = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa DPR omette la definizione della residenza delle societa'; la resa Testi Unici "
    "coincide con la versione concorde delle due raccolte del 27 agosto 2026.",
)

_LD_6BIS = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Leggi delega colloca il comma 6-bis dentro il comma 6 dell'art. 13 e rende "
    "l'annotazione dell'art. 5 del D.Lgs. 87/2024 in forma diversa; le rese Decreti Legislativi "
    "e Testi Unici coincidono con la versione concorde del 1 gennaio 2025.",
)

_DL_OMESSO_34BIS = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Decreti Legislativi omette il comma 1 abrogato dell'art. 34-bis e la nota (52), e "
    "aggiunge la prefazione; le rese Codici e Leggi delega coincidono con le versioni seguenti, "
    "anch'esse sprovviste di prefazione.",
)

_DL_OMESSO_18BIS = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Decreti Legislativi omette il comma 1 abrogato dell'art. 18-bis e aggiunge "
    "prefazione e nota sul D.Lgs. 32/2001; la resa Leggi delega coincide con la versione "
    "concorde del 12 gennaio 2025.",
)

_000G0112_LETTERE = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Decreti Legislativi omette la lettera a) dell'art. 12, il comma 1 abrogato "
    "dell'art. 12-ter e le lettere dell'art. 13; la resa Leggi delega coincide con la versione "
    "concorde del 1 gennaio 2025.",
)

_005G0232_FERMO = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Codici e' ferma alla revisione precedente: omette la Sezione II-bis e le "
    "annotazioni di abrogazione del D.Lgs. 212/2025; la resa Decreti Legislativi coincide con "
    "la versione concorde del 24 marzo 2026.",
)

_005G0233_LETTERE = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Decreti Legislativi omette le lettere dei commi; la resa Codici coincide con la "
    "versione concorde del 15 agosto 2025.",
)

_005G0233_ABROGATO = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Codici contrassegna come abrogato l'art. 120-quinquies e omette le note (83); la "
    "resa Decreti Legislativi coincide con la versione concorde del 7 aprile 2026.",
)

_006G0171_LETTERE = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "Le rese Codici e Decreti Legislativi omettono le lettere dei commi (artt. 22, 26, "
    "206-sexies e 219-bis); la resa Leggi delega coincide con la versione concorde del 9 agosto "
    "2025.",
)

_LD_PUNTO_E_VIRGOLA = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Leggi delega omette il punto e virgola dopo «e successive modificazioni» (art. "
    "318-octies); Codici e Decreti Legislativi lo conservano, come le versioni seguenti.",
)

_LD_008G0104 = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Decreti Legislativi mantiene la numerazione «l.» e le lettere dell'art. 247 che la "
    "versione concorde del 31 ottobre 2025 non ha; la resa Leggi delega coincide con essa.",
)

_LD_ENTITA_011G = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Leggi delega lascia «&amp;» non decodificato nell'indirizzo della nota (111); la "
    "resa Decreti Legislativi lo decodifica.",
)

_20G00065_VECCHIE = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "Le rese Atti di recepimento e Decreti Legislativi reintroducono la definizione «impianto "
    "di produzione di elettricita'», assente dal 1 gennaio 2026, e annotazioni senza rinvio; la "
    "resa Leggi delega coincide con le versioni concordi del 1 gennaio e del 23 maggio 2026.",
)

_DL_OMESSO_ART2 = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Decreti Legislativi omette il comma 4 dell'art. 2, abrogato; le rese Atti di "
    "recepimento e Leggi delega lo conservano.",
)

_LD_PUNTO_21G = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Leggi delega pone un punto dopo il marchio di abrogazione dell'Allegato VIII; le "
    "rese Atti di recepimento e Decreti Legislativi coincidono con le versioni successive.",
)

_LD_TITOLO_221 = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Leggi delega scinde il titolo dell'art. 221; Codici e Decreti Legislativi lo "
    "mantengono unito, come le versioni successive.",
)

_LD_NUMERI_23G = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Leggi delega omette i numeri dei commi dell'art. 34; Codici e Decreti Legislativi "
    "li conservano.",
)

_RD_OMESSO_336A = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Regi decreti omette l'aggiornamento (336a) sul saggio degli interessi legali "
    "(decreto 10 dicembre 2024); la resa Codici lo riporta.",
)

_RD_COMMA_299 = OverlapException(
    _ARCHIVE_REVIEW_EXPIRY,
    "La resa Regi decreti conserva il comma 3 dell'art. 299 cod. civ. nella redazione "
    "precedente; la resa Codici coincide con la versione concorde del 19 novembre 2026.",
)

OVERLAP_EXCEPTIONS.update({
    # 008G0098, 2026-02-18.
    "ea2aa0085a9480b5e0fbd27f000d1ee0185b05391193e489048d7e30c70a1ec2": _DPCM_008G0098,
    # 086U0917, 2024-10-09 al 2025-06-18 (resa DPR) e 2026 (resa Testi Unici).
    "17760eece7bf3591560092b013ea204fff0674e02dff626ea0734e239b1d61c6": _TU_OMESSE_LETTERE,
    "60c4ccc78a2c6935f77ffd64ad643eb347493879bad1c62fe0cf81dc22f1de2b": _TU_OMESSE_LETTERE,
    "49cd14330d968f2a3f6f95ead8917810337d6fa70f8442cea831eacbbf8096c6": _TU_OMESSE_LETTERE,
    "c25b0358b5afe7aaa618ea72d86ddedede3785fd2d91da8b494e9dde6e605bfa": _TU_OMESSE_LETTERE,
    "c383007375eb45096e6d871ad9371142483b5017e1968147aba1617a21f83231": _TU_OMESSE_LETTERE,
    "d5f3e4d1411b1f7695c389928fbabee0fbd74eb36e7635e9f278c6f6df3fd04e": _DPR_OMESSE_249,
    "e7825ce9d3263459f6a2e1f0cdb071f83573472513926731673040737cbfa927": _DPR_OMESSA_RESIDENZA,
    # 090G0384, 2024-06-29 al 2024-10-03.
    "c874c49a3818d0b1628e56491b3b9838e3b3fc2cf89fde76158a1cebf2c64163": _LD_6BIS,
    "11a1411bee260c464afa44105a962e531c381a5e2809016702c1e580f93c7a99": _LD_6BIS,
    "f2624953ed9a6c65581b3f9175a4e5dd4baf1054897aa9b5121d62e181bd7b12": _LD_6BIS,
    "b40ba20bd10d7c21183f0d295de739f59577ecbecfe338ea44ffa64e9dbe3be2": _LD_6BIS,
    "76d4cf744aeb8f0d27c8151b2ddb747ebde04e87badffc9d7c5c5f72466bc0bf": _LD_6BIS,
    "b937bc131fce542f1ea08b8ad87ce458f18d6d3a6108b2ed71b4fe07bf2b8d02": _LD_6BIS,
    # 093G0007, 2024-11-29 e 2025-04-03.
    "2399b254d5cb4c05b049eb3b25c1ef409c563084e08037389a5b54c7866662b1": _DL_OMESSO_34BIS,
    "cd7508ddcab9ffe96234816927a027c18535eaebf939713f68d6ccef55c8569a": _DL_OMESSO_34BIS,
    "91199e17112596b90224cb8f993aebdbb303518a13348a41345f25715023e5ff": _DL_OMESSO_34BIS,
    "4334e79db13ab9328ad42c800e489c8b5cad6f5b6b9f6457f754946f58271958": _DL_OMESSO_34BIS,
    # 099G0098, 2024-08-08.
    "5c83fb32eaa07a52f28543e9b712c42cf6e460dbf218eff7f19c854a6ae4e2fa": _DL_OMESSO_18BIS,
    # 000G0112, 2024-06-29.
    "cf699ed7b5c75e30e5da275f616bd93c08fff07ca4b4a9e63e33be6d5a155020": _000G0112_LETTERE,
    # 005G0232, 2026-01-23.
    "5e63c1724d5f5560cf532a7535343b77c74d6df9766672d82216084980b3835f": _005G0232_FERMO,
    # 005G0233, 2025-08-10 e 2026-01-23.
    "437333fbb3f0dab4b6534930c6c4e18be1b518cbfd803c6d6b37694b8bf10fd1": _005G0233_LETTERE,
    "0f51557dc728efc528cd5b067dab2447d99bc5c41062dc0ad564f0c33739dbd2": _005G0233_ABROGATO,
    # 006G0171, 2025-07-20 e 2025-08-09.
    "6b41e1919d08363590d56d20c431aa34a6fbaea64323f6c6eb7abbae552a442c": _006G0171_LETTERE,
    "6831a34a8e3e7c81c690f3abb92f9834770b316ea7fd7a02638dbd6bce7cebb0": _006G0171_LETTERE,
    "f62f9a2fae22c4c7a14683d70b5bdb87b41ebce0964e0c68242cde78c089ec02": _LD_PUNTO_E_VIRGOLA,
    "eeaa663da9ea6d0735dfcb1eb999d1a041f227db13bd42aa3617d9044e76b985": _LD_PUNTO_E_VIRGOLA,
    # 008G0104, 2025-08-10.
    "3aedb38420a4c2ca27e0f85318f3c44d8c768fd6668c02d319f508cc08f3d860": _LD_008G0104,
    # 011G0160, 2025-08-21.
    "f70067891f66e1bfcf54eacc4166bec600378d242b0a29796650c52b3000e094": _LD_ENTITA_011G,
    # 20G00065, 2026-04-19.
    "8a339d8d5c797a9678bae39a760dbaafd4028f585c553c2f63af2fd60475109e": _20G00065_VECCHIE,
    "71581a06d72ecf3df3074809c30a6d88f06175ae8ee35cafd554575846b83e25": _20G00065_VECCHIE,
    # 21G00214, 2024-12-28 al 2026-01-24.
    "ec1a57aacc37c0f0ea86927a3741d0a8e722b5063df411275fa760498c7a1e0b": _DL_OMESSO_ART2,
    "d17af01952cce4c48676fa790106867b77195ac89298f0dc4a926eb8bd9fd316": _LD_PUNTO_21G,
    "e5c3957e5c26fa67497040d6179183a23bdb743b2359d397ad1c78b58e527528": _DL_OMESSO_ART2,
    "ca534dc5b6eb13fa3f59779a08fca35b197ae40aee20d4dce1dbfbb37039f526": _DL_OMESSO_ART2,
    "b9a932d2f979ce03459d43a837d8d15ddfabdab2def6a89a2204cc38e769688a": _LD_PUNTO_21G,
    "042f02c6b7d4248c88cb77b4ce3b30112a41107b94b1da31859739c399f03904": _DL_OMESSO_ART2,
    "fd2a35a4faa3b3209645916b45c0ed4d4669e0b8c460610336d9b8d2eb37178d": _DL_OMESSO_ART2,
    "329961d609b6f3b45da58dc90b5172245ce0b77573d2084a6f25a46cd171fac7": _LD_PUNTO_21G,
    "586b8d8814674feaae34993d9a244a049f9364e9959839435bf09ac4716b8182": _DL_OMESSO_ART2,
    "872a7f7bf86fd946ccc9bdc6b5db237c8da65beb6629b1f0bb32f18c2267357b": _DL_OMESSO_ART2,
    "a73f64eff58c6342804b8315ca3d83a9e1415db70470c0720e864369a756ce66": _LD_PUNTO_21G,
    "7749dbcd7940bdcfd24409af0c6733a731e7138f9efe266f65f8e6c009356d75": _DL_OMESSO_ART2,
    "aca512a7fefda53bf88fad7dc4f18b0e4d5f4146c647098fa853ff00d4effcdb": _DL_OMESSO_ART2,
    "6c3ed526de7737a822774c211f339f1e9d8be16b0add218039afaec0d316ebbc": _LD_PUNTO_21G,
    "056713c016f009563044a337915e825238b35611cd630b8559c94065fb3d794e": _DL_OMESSO_ART2,
    "ec7d84b5d849eb4fc93520f06b58b997c376d55b869a9eb3e47138b3bbf12ea0": _LD_PUNTO_21G,
    "bad903f92aa928c4c27ebea30a7dd784289ae8811d96b0398360d19fd850c902": _LD_PUNTO_21G,
    "7676300d66d8df2d1b4154852fc24720fcae47c60a23d073cd40c9395320daf9": _LD_PUNTO_21G,
    "a18ea17756d6e49da51d2e525de125200cfd1d3fa8673d4f536e6bd11ca8130c": _LD_PUNTO_21G,
    "80edecc9e40b3dba3c00da8d0aeebdeec68b18a01e343e4218e8fae5c0665e73": _LD_PUNTO_21G,
    "577dd78505d3e49661a4ffc250d7004b9baa85938d1e2fbe61f3a68f985d4109": _LD_PUNTO_21G,
    "afd2ef061061ce8a1a811702357bdc485fd3f8652c2918e250f30ee78a2bf179": _LD_PUNTO_21G,
    "b12c030b87d0872b5e18061b9fae57c41d86327d0c355f321d84ee24dadac763": _LD_PUNTO_21G,
    # 23G00044, 2023-05-30 al 2025-09-10.
    "70f475e572ce045041484a27b2793dd0087e9199e0e02a7c6139177f07ce5016": _LD_TITOLO_221,
    "fab14d0916e88eaadc3b19b57e83e7c8086b36bb62c623f30e7300a46e0dc2c2": _LD_TITOLO_221,
    "261431907a400090a37a83bb53fa13bcab9e5c6d5e62317696de0d3242ba8cc8": _LD_TITOLO_221,
    "85954ac1136b72771fc7a83de2d8b6cb890886389ff78a5eb707daaf15a57c82": _LD_TITOLO_221,
    "f01bf6aa781a53ec9cd60e5c1537ce8a331dd5b65f094de5d7c46b6e7116aef3": _LD_TITOLO_221,
    "1551349dda8ba8d3eaf7ac8734466b0554a426fc0c2d3ea2c9e665aea804d1d4": _LD_TITOLO_221,
    "a9a9477c28961d280b76af64f1ec4b033b000856d8025fc071ddb1373bcb7f7a": _LD_NUMERI_23G,
    "1b5ec75f35a4dd52df76177de8a8651b5225c34c6453895a1b161518a415f718": _LD_NUMERI_23G,
    "c4d1a87c89b4406cd3766b78e980d798c776d35f105703179db3e21324f3486b": _LD_NUMERI_23G,
    "f1eefc4eb8ac37863c455bd757c829aa13c1946611fa602350c33a466474473f": _LD_NUMERI_23G,
    # 042U0262, 2025-07-03 al 2026-04-29.
    "4c4b8c70f32cc33e38f5d922ae43442482175595cb44769cfb2e97174e7160dc": _RD_OMESSO_336A,
    "bce3a8376ad9e63bf7e01235360842f65de1e8ca83246c57576d6162da4a3e69": _RD_OMESSO_336A,
    "070a3ebac8b4f9a7d613eb2587f7c6887b39d6e83cb26a6d66777d09d5569f90": _RD_OMESSO_336A,
    "336b6443b01130469548b3269835c0dc5e98ea0f51da4aee4c6b72bf2a286a53": _RD_COMMA_299,
})

# Temporary digest-pinned, expiring baseline overrides for pre-history-sync
# snapshots. Empty after the 2026-12-14 verified snapshot published to main.
BASELINE_EXCEPTIONS: dict[tuple[str, str, str], BaselineException] = {}
