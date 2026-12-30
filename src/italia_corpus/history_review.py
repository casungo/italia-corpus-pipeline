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
    expires: date | None
    reason: str
    empty_directories: frozenset[str] = frozenset()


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
    expires: date | None
    reason: str


type OverlapSource = tuple[str, str, str]  # archive, XML SHA-256, rendered body SHA-256
type OverlapKey = tuple[tuple[str, str, str], str, OverlapSource, OverlapSource]


@dataclass(frozen=True)
class OverlapException:
    expires: date | None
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
# Every exception below is pinned by exact shortfall + empty directories,
# exact inventory set SHA-256, or exact 3-way XML SHA-256; any upstream drift
# fails closed immediately without needing a calendar expiry.

_EMPTY_CONVERSION = "LEGGE_19400418_562 è presente solo come cartella vuota."
_EMPTY_DPCM = "Il DPCM 14 ottobre 2026, n. 223 è presente solo come cartella vuota."
_EMPTY_DPR = "Il DPR 30 giugno 2000, n. 230 è presente in V solo come cartella vuota."
_REGI_OMISSIONS = (
    "9 cartelle vuote. Nelle cartelle con più pubblicazioni M, "
    "il pacchetto contiene un solo XML per cartella."
)
_ROYAL_DIRECTORIES = frozenset(
    f"REGIO DECRETO_{suffix}/" for suffix in (
        "19390328_2245", "19390616_2246", "19391012_2247", "19391012_2248",
        "19400219_563", "19400415_564", "19400516_565", "19400610_566", "19400611_567",
    )
)
_CONVERSION_DIRECTORY = frozenset({"LEGGE_19400418_562/"})
_DPCM_DIRECTORY = frozenset({"DECRETO DEL PRESIDENTE DEL CONSIGLIO DEI MINISTRI_20261014_223/"})
_DPR_DIRECTORY = frozenset({"DECRETO DEL PRESIDENTE DELLA REPUBBLICA_20000630_230/"})

# Audited on 13 December 2026 against the collection catalog. Each entry pins
# the exact shortfall between the catalog count and the indexed identities,
# the audited found floor and the empty directories. A refreshed edition that grows the
# catalog and the indexed acts together keeps the review valid; a growing
# shortfall (a new catalog entry without an indexable XML), a found count
# below the floor, or a changed empty-directory set fails closed. Every ZIP
# XML member must still be indexed: the plan rechecks the full ZIP membership
# against SQLite before this review applies.
CATALOG_EXCEPTIONS = {
    ("Atti normativi abrogati (in originale)", "O"): CatalogException(
        177, 123869, None,
        "Mancano 177 XML già nello ZIP. 11 cartelle non contengono un XML. "
        "Restano 166 unità di catalogo senza un membro identificabile.",
        (_ROYAL_DIRECTORIES - {"REGIO DECRETO_19391012_2248/", "REGIO DECRETO_19400611_567/"})
        | frozenset(f"LEGGE_19400418_{number}/" for number in range(559, 563)),
    ),
    ("DL e leggi di conversione", "M"): CatalogException(
        1, 7449, None, _EMPTY_CONVERSION, _CONVERSION_DIRECTORY,
    ),
    ("DL e leggi di conversione", "O"): CatalogException(
        1, 7449, None, _EMPTY_CONVERSION, _CONVERSION_DIRECTORY,
    ),
    ("DPCM", "M"): CatalogException(
        1, 363, None, _EMPTY_DPCM, _DPCM_DIRECTORY,
    ),
    ("DPCM", "O"): CatalogException(
        1, 363, None, _EMPTY_DPCM, _DPCM_DIRECTORY,
    ),
    ("DPCM", "V"): CatalogException(
        1, 363, None, _EMPTY_DPCM, _DPCM_DIRECTORY,
    ),
    ("DPR", "V"): CatalogException(
        1, 47764, None, _EMPTY_DPR, _DPR_DIRECTORY,
    ),
    ("Regi decreti", "M"): CatalogException(
        9, 91337, None, "9 cartelle prive di XML.", _ROYAL_DIRECTORIES,
    ),
    ("Regi decreti", "O"): CatalogException(
        363, 90983, None, _REGI_OMISSIONS, _ROYAL_DIRECTORIES,
    ),
    ("Regi decreti", "V"): CatalogException(
        363, 90983, None, _REGI_OMISSIONS, _ROYAL_DIRECTORIES,
    ),
    ("Regolamenti governativi", "V"): CatalogException(
        1, 1943, None, _EMPTY_DPR, _DPR_DIRECTORY,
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
        None,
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
        None,
        "O e V contengono un XML per cartella. M conserva più pubblicazioni nelle stesse "
        "cartelle. O e V omettono 169 identità in comune e 185 distinte ciascuno. "
        "M ha un solo originale per ciascuna delle 539 identità e versioni datate distinte.",
    ),
    "DPR": InventoryException(
        "MOV", _DPR_MISSING, None, _DPR_REASON,
    ),
    "Regolamenti governativi": InventoryException(
        "MOV", _DPR_MISSING, None, _DPR_REASON,
    ),
    "Decreti legislativi luogotenenziali": InventoryException(
        "MOV",
        {"O": {"extra": _LUOGOTENENZIALE}, "V": {"extra": _LUOGOTENENZIALE}},
        None,
        "M omette 043U0381. O e V contengono lo stesso XML originale. Regi decreti e "
        "Atti normativi abrogati usano lo stesso codice per un atto con URN di regio decreto.",
    ),
    "Atti di recepimento direttive UE": InventoryException(
        "MOV",
        {
            "O": {"missing": (1, "d45985dba140addffbb6212d0bc0aff9ce74ca69286a49f6b5c80ea48369c22d")},
            "V": {"missing": (1, "d45985dba140addffbb6212d0bc0aff9ce74ca69286a49f6b5c80ea48369c22d")},
        },
        None,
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
    expires: date | None
    reason: str
    mode: str = "adopt"


def wording_sha256(markdown: str) -> str:
    """Digest of the normalized legal wording, stable across link drift."""
    from .law_history import _body, _plain

    return hashlib.sha256(_plain(_body(markdown)).encode()).hexdigest()


# The following historical transitions are keyed by both audited wordings.
# Like the O/M pairs, 3-way current pins, inventory pins and dated overlaps,
# they do not age: any byte-level or set-level drift fails closed immediately.
REVIEWED_RENDITIONS: dict[str, RenditionReview] = {
    # Normattiva regenerated thirteen archive editions on 22 December 2026 with
    # a changed export engine. Each entry pins the normalized wording on both
    # sides of one verified event, arbitrated against the direct export of the
    # same day: adopt when the direct export confirms the re-export, pin the
    # verified text when the re-export regressed.
    "002G0139/2026-10-31/versione": RenditionReview(
        "637e025f01b0ea8e0ac448ebb5e1c3940660eb4158318a079c49ddbe57707478",
        "45a82340af05afc939bccc86a7d8b4e7921096400f2bfbd216bb964341e01f83",
        None,
        "Re-export del 22 dicembre 2026 regredito: mostra il comma non abrogato mentre "
        "l'export diretto as-of 2026-10-31 mostra l'avviso di abrogazione (D.Lgs. 186/2026) "
        "coincidente con il testo verificato.",
        mode="pin",
    ),
    "090G0363/2026-10-31/versione": RenditionReview(
        "c31686ddc0bc2411e975c02985be9ab5ab6557bc74104336007dba49c5e58d4d",
        "731d24314ef3589596757ae837a5240fccca152fc6253fcd9b03953ef375cb69",
        None,
        "Re-export del 22 dicembre 2026 con annotazioni aggiuntive; l'export diretto "
        "as-of 2026-10-31 coincide con il testo verificato.",
        mode="pin",
    ),
    "22G00133/2026-11-06/versione": RenditionReview(
        "0614cd5e01c44b3c855463b258908804ef8c49cb843257cf6fec11e1bfcb7c81",
        "8d343f4ab740f0db2178685098b4a305610a0bda8e74c7e90ec3c52ff1e9ff1e",
        None,
        "Re-export del 22 dicembre 2026 con 4.545 caratteri in meno; l'export diretto "
        "as-of 2026-11-06 coincide con il testo verificato.",
        mode="pin",
    ),
    "074U0689/1975-03-29/versione": RenditionReview(
        "75ebc74bd6b010eb283bab21512ce6502f5a48e471a0dcb2c109887fafdd5e32",
        "6470dd1e12816bba4383f186165d35b99fd587aa73e9d81d0355a0a0e7eb727c",
        None,
        "L'export diretto as-of 1975-03-29 aggiunge «1973.» dopo «31 dicembre» rispetto "
        "al testo verificato; il re-export diverge ulteriormente. Si conserva il testo "
        "verificato fino a una resa diretta stabile.",
        mode="pin",
    ),
    "005G0244/2026-04-25/versione": RenditionReview(
        "2c126a42233f85eddf854b72d910ae1612f914e68d33652e53db735301ff420f",
        "3cf3a48f95a1159a7c415b33f6222457653047afe694f1208a5013d6f637f4e8",
        None,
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
        None,
        "Aggiornamento di V del 24 dicembre 2026 (coincidente con l'export diretto): "
        "corretta la punteggiatura finale (';' invece di '.') prima della lettera f-ter.1 "
        "rispetto al testo di M.",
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
        "reason": "20G00067: diversa impaginazione delle rubriche degli articoli 6, 12, 18 e 20",
    },
    (
        "49c7921d14c3c19d59bdbb66e941288113af1d9f387efa83369852ccb83b2932",
        "709c22b3e7c2409f545e15937f612a56eafb9eed139eca160ba767ad6cb21a95",
        "9ea1523a1542b340cfcddd64b4de4bdfb758e90555e1699684064a302f6949f8",
    ): {
        "selected": "M",
        "reason": "15G00146: la resa testuale coincide con M alle due date interrogate.",
    },
    (
        "c47ebc129e65a46bf360f300d29afe673bea165a6cebad9b3bfd16de16c163e9",
        "5b7acf4523fcd57184eaaae09e40cb02dfeb595681410f22026284ef7125f0af",
        "2f0adadb218a273406db5d44d8f94aab264cb39d70704389568804d163363fc0",
    ): {
        "selected": "M",
        "reason": "24G00026: la resa testuale coincide con M alle due date interrogate.",
    },
    (
        "c118bc4b52ab363057334594e0b9d3f2765fbc7cf371a221f7bdef8547c911c1",
        "d3b912ce39dcd4411a9d0f4a1f93713014db6abd6acf39a1244d809fb9f5dc04",
        "8ef09737d9ecf8ee37874f683770d9a90ce7fbbc39d612d84662166bdeda21b9",
    ): {
        "selected": "M",
        "reason": "24G00192: la resa testuale coincide con M alle due date interrogate.",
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
        "selected": "M",
        "reason": "057U0361: l'esportazione diretta applica gli emendamenti della l. 180/2026 "
                  "assenti dalla resa archiviata (382 righe di resa differenti); versione invariata.",
    },
    (
        "1120d53f5e87d16d40ea2a5ca5192ce38b4ceb2dde4a1fed14044ef7e0020e8d",
        "15dba664be66563e4006b5199d37f86aa988a23ae166fd53058d54ec109407a2",
        "c212c6bbaef6ae5dddbc8b3dcf5bf9ce211f6ea6b13241b146be100a568de8ce",
    ): {
        "selected": "V",
        "reason": "072U0641: la tarffa allegata e' resa con larghezze di colonna diverse; "
                  "la resa V coincide con l'esportazione diretta alle due date.",
    },
    (
        "44518151e10ed5a5d9a702f9e06ea295087526738ecc410917e135bac5e73a58",
        "e0d1e1b274c392a8d615825785500107f74e2b36b5eeed3102690b65328bb438",
        "9471619d16984b66b4f9c374b5d14551d578599b92f2849a40c8b4bb6f99e479",
    ): {
        "selected": "V",
        "reason": "074U0689: l'anno '1973' della cella e' ripartito su riga separata nella resa "
                  "archiviata e unito nel resto; la resa V coincide con la diretta.",
    },
    (
        "e8208712e069336cf05fd34c7056c44bd43375640200067d6523cbbd6aa21a2b",
        "78ebb5ee61a0d864810732e741f5bc8415ec6cda08fccdc06a93b18c838af4e6",
        "27d789111910a242a0f4482fb91d8ff29c2405cb8bc6af9d10442e94b966b271",
    ): {
        "selected": "M",
        "reason": "091G0272: sillabazione 'indi-cate' nella resa archiviata contro 'indicate' "
                  "nella diretta; il resto del testo coincide.",
    },
    (
        "c888f08a1e41eb9066c174b3e3a0a965e4b06855b1de0c40d3c5a5057c3f08fd",
        "1f4d1352c63755b5fd57f2c924839ae8ab757ec2d5b9717ad2cd2b128ba5faac",
        "0bdb6b37ff013b596ada5f3f483330df25d4e73aad674ac10c26ed4cb6563f0e",
    ): {
        "selected": "M",
        "reason": "096G0254: le modifiche sono rese come testo tra parentesi nella diretta e come "
                  "rinvii nella resa archiviata; il testo delle norme coincide.",
    },
    (
        "57b405e1feffe8607275ec30c45a89226ba2c47ed494c34f33f934223e04028e",
        "5398ed66c0fa83d2611efacbc95efd99a294945b967bd1282ad1f14e6599b18b",
        "6dc0d3bdbbe589a464892519cec703a363ca0348cd6ed69b4388fb6c8ce38c43",
    ): {
        "selected": "M",
        "reason": "097G0257: l'adesione ai verbali e' ripartita su righe diverse dalle due rese; "
                  "il testo coincide.",
    },
    (
        "9585bfcfc2f1f8745d73fb9a0972421a556ad4418e7181d23854ca9849adbd29",
        "e0c46702307eb19fb0931a34991f43ebcd4890607ceb1dcc7b839487e5179f42",
        "db7663b6a178bea91bcc8e1ae42d93ceb6a0ad12c0d10e9e1ff5d858fc13d39b",
    ): {
        "selected": "M",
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
        "selected": "M",
        "reason": "097G0499: numeri di comma ('2-bis.', '3-bis.') presenti solo nella resa "
                  "archiviata; il testo coincide.",
    },
    (
        "c3c08e1e620939d861c4727f16e2ba39465e05674c2fc7075be3b880bd8b47d4",
        "ed15850626b4b513b0ae2265c60a3f8e56b0e80c6fa2e3aa0a10eeca337f86a7",
        "ccd1e25afb6417f2324ca4ef9d1203a29b781774ddb342a3a4888c962b8ee593",
    ): {
        "selected": "M",
        "reason": "099G0098: numeri di comma ('1.') presenti solo nella resa archiviata; "
                  "il testo coincide.",
    },
    (
        "08a0bd928ca91e1b0b50c1c867fbd7bbc528f38e762bacb55d6707d9f3ee0fcc",
        "8ad3d56d63c843a3cf96b5a8abe454c943c22b5f04e36c5c8b5c885a2209c450",
        "8316d6b57c1a580bdca7b7e16285ab539e99aaa6da3c1448f1fe595a39c4b9c3",
    ): {
        "selected": "M",
        "reason": "000G0112: numeri di comma ('2-bis.') presenti solo nella resa archiviata; "
                  "il testo coincide.",
    },
    (
        "88c9b11fd851c8be35a85d8995a8111f69509df8149907f9f2d2d254753801b2",
        "1a11b622a37a00ecaeee835ccd8e427a64dc2afb17b2faea151e033bcc25d636",
        "9ee857759353c73464612cc2867a74ac428e1b4617e7214c7c0a26a0b0be8959",
    ): {
        "selected": "M",
        "reason": "14G00190: riga vuota dopo la virgoletta nella resa archiviata, assente nella "
                  "diretta; il testo coincide.",
    },
    (
        "656fa2813e793d6105b426e9df1e7e52226a294a4e4494a4eb0b9c907d986c2a",
        "4cce31e1a6da888f1d77a214f74c4f40dbb40cab8616fd83644c17ebf3210eab",
        "d962844fcaeb7f2a0399f3957781e552fffb70b37db764ed7d02efa831702aec",
    ): {
        "selected": "M",
        "reason": "24G00191: il rinvio all'art. 37 del d.l. 223/2006 e' reso come collegamento "
                  "nella diretta e come testo tra parentesi nella resa archiviata.",
    },
    (
        "b4b86ec8cab0864e5c00a15c2b6950c5b5a8fbf465b4cf9185edc49918e40bae",
        "99442fbac8410e0023ab711d1fe82968fa55ef78a89db123bf5ae976b0560e64",
        "2beba14d002b7229e24efc230e29ab5a2c3d4a60e02bc1dd009967e4d2fcb4f5",
    ): {
        "selected": "M",
        "reason": "011G0066: le note editoriali sono rinumerate ((89) contro (48)) tra le due "
                  "rese; il testo coincide.",
    },
    (
        "674925cf31863c7ecbade1ff6bf66d114c463f939e686d96cb669937a80bb907",
        "aa7b0efb94d4d0f96a2436b7197da26215d81d220d4cc5bb8f6b3c024e8e7e51",
        "5c4c0a012eebee6a52cbd8fe922e346346c7db234c01a9e081e44fec36226574",
    ): {
        "selected": "M",
        "reason": "23G00222: la rubrica dell'articolo e' unita all'intestazione nella diretta e "
                  "resa su riga separata nella resa archiviata; il testo coincide.",
    },
    (
        "1d4b90406586a05390ddccfa7b427beb08bd999c14e312ea6eb7fef0eb53477e",
        "da96314ac831b80ef70c73c3eeb41ae88085a3bb15f2ec5bc0c7118f296b3f84",
        "605415d444e398c8e03de0f3960c95e8c0d662c4393624b67c0f244c1852e520",
    ): {
        "selected": "M",
        "reason": "25G00124: il fac-simile dell'allegato tecnico e' reso con larghezze diverse; "
                  "il testo coincide.",
    },
    (
        "96252ecb4931654436cbd88fb7036002fb83716066777325165b32d804f266cc",
        "a6441359212de3cfa0a75ffa9144aa9c49c6595336b9f050d2db6316ee43a985",
        "86d630cd349dee9a9fe1bf51a92fa8685154adb337f48726b006b93b3992aa5e",
    ): {
        "selected": "M",
        "reason": "097G0490: elenchi numerati resi con capoversi uniti nella diretta; "
                  "il testo coincide.",
    },
    (
        "ba6ce93f73776dd31e2bf628ef995163d8c7bf7992f05cf885f2086d69bc87f6",
        "5bd7532d0faf1c3668c826ad9dc2ed7bed9edb0d2d832958cb012418bee34e1a",
        "e28e1400bd6404deee276ca6c674066dead33f4dc8781c463bb5d4daade26ea1",
    ): {
        "selected": "M",
        "reason": "042U0327: separatori di rubrica resi diversamente (revisione resa 10 maggio "
                  "2026); il testo coincide.",
    },
    (
        "ba6ce93f73776dd31e2bf628ef995163d8c7bf7992f05cf885f2086d69bc87f6",
        "5bd7532d0faf1c3668c826ad9dc2ed7bed9edb0d2d832958cb012418bee34e1a",
        "ac10354b2c369dbc414329cad1dd9b89f301e46e96059c293a554e2a9b4e1dd6",
    ): {
        "selected": "M",
        "reason": "042U0327: dal 28 dicembre 2026 l'esportazione diretta corregge due righe di "
                  "intestazione ripetute ('Art. 116.' -> 'Art. 116-bis.', 'Art. 152.' -> 'Art. "
                  "152-bis.') sotto '## Art. 116 bis' e '## Art. 152 bis'; il testo normativo "
                  "coincide con M (revisione 10 maggio 2026).",
    },
    (
        "5e7d8e4fc5577c49639212fec87fd62cab5becffdd60aeb0cd51fad9a2b8293c",
        "cc82e6dc63a04be56d44bc61523a10d5b8c6888247896604ee937cb02d973d36",
        "42e92e5d8f12181bffd538f629cd4d5a93efafd947da60dd860ee9ed0702be7d",
    ): {
        "selected": "M",
        "reason": "065U1124: tabelle degli allegati rese con bordi e a-capo diversi; "
                  "il testo coincide.",
    },
    (
        "5bbc5f767dd68031c74708adcd994cf31011ae1f3ba6824fa225d38fe5857a6b",
        "e500a606135148fde8cb660b799bdf77dc5f691b8a1ea7306079d59b1dbe8bbd",
        "246e9161920be2155d4a967317d8891c08c61f5044297e929c3db05eded99e7a",
    ): {
        "selected": "M",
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
        "selected": "M",
        "reason": "005G0104: M e diretta recano entrambe la vigenza 2026-12-24 (lett. f-ter.1) "
                  "assente in V; sola differenza di punteggiatura finale ('.' contro ';') "
                  "prima della lettera f-ter.1.",
    },
    (
        "b81ea1885ebc27768457cc3161d2b001fcf2ab1594e081b0a31366e43d9984a1",
        "d3bdaf9a4830843adf429cbfc22d59676e56dc5cc3e2c9a9757b469b911a88bb",
        "e7f302153c33b275bde78a2e121676ab5408e30ead30827414f9a185f7a196a6",
    ): {
        "selected": "M",
        "reason": "042U0262: M e diretta recano entrambe la vigenza 2026-12-30 "
                  "(AGGIORNAMENTO 356 all'art. 1284, decreto 14 dicembre 2026) assente "
                  "in Codici-V (2026-11-20); la diretta corregge solo l'intestazione "
                  "ripetuta 'Art. 1159.' -> 'Art. 1159-bis.' sotto '## Art. 1159 bis' "
                  "e gli spazi attorno agli aggiornamenti (43) e (96).",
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
# difference; the reason states what was checked.
REVIEWED_EXCEPTIONS: dict[tuple[str, str], dict[str, str]] = {
    ("9616eccdb996d01d635d9bafb5396d938398fc0cd2a68e56e52bf55ae53bf2d0",
     "98525eb6fcde220dcb04a42cb4688a76068ddb94974e018562cf14438404dbab"): {
        "code": "000G0304",
        "reason": "Variante di battitura nella stessa riga: 'testo unico mi ordine' (O) contro 'testo unico in ordine' (M)",
    },
    ("c6975025d680e58153a5b6a60033f40842b47a82f40cd707c2144bc782d369f3",
     "d1891f2205028886067633ab913d8939b1c49646ad1a4ce5240daadcc67856e6"): {
        "code": "085U0298",
        "reason": "Cifra della data: '1° settembre 1967' nel fac-simile, '10 settembre 1967' nella resa M",
    },
    ("a8e28122a5a9cf8619eae154c4cb6f8797421b157f009efe0cb602409e5b8de3",
     "aaf0c49df7a8bee0198bda4b1155bc0e4e6868153758e08147e073fe021cb4bb"): {
        "code": "091G0096",
        "reason": (
            "Il fac-simile duplica l'intestazione 'TITOLO I DISPOSIZIONI GENERALI' come "
            "riga di testo prima dell'ancora; colla di 26 caratteri oltre il tetto. "
            "L'originale in Atti normativi abrogati è identico all'XML M del DPCM."
        ),
    },
    ("4a36f56c0723ee04ec2fc66fa7b868a10222f5adcf468ee3387bc00dfbe09d34",
     "a08c7c66a951b40c87b68b3b1ce7ff4ab0705f9831bc6006bb0b578d827c0496"): {
        "code": "099G0118",
        "reason": "La resa M numera i commi ('1.', '2.', ...); il fac-simile li lascia senza numero",
    },
    ("68984a7932eed6e5023540da9d4a2d48bfb9e59f2ace9f920d3968967d8a0d62",
     "35058af43aa73e820418599865ac0d6cb57c696e410b5138ccd427bf77633746"): {
        "code": "20G00198",
        "reason": "Tabella degli impianti resa con escape <BR> e barre differenti nel fac-simile (5 righe di tabella)",
    },
    ("e792175f36266ec40b6067bfbeacd0e56a214f9d9c835909fade7c27dbba1b37",
     "12bfbb48afb80825b0e93b34fe58f7a89dcb5226cb1599b3b047123b9174193e"): {
        "code": "22G00111",
        "reason": "Note rese diversamente: la resa M spezza le note in piu' righe e aggiunge voci ('Si riporta il testo...')",
    },
    ("1b9f505ad90b45db9f24a5147515ed4be8ea931333c407872ee4e8120ae9c207",
     "17fb36805e2bf24d43e17ef04f7aba65cdaf3a3f4feef19ad07cd93ce1eae2f4"): {
        "code": "22G00201",
        "reason": "Il fac-simile contiene solo note e rinvii (con parte di provvedimento in formato grafico); la resa M riporta l'intero testo richiamato (1564 righe)",
    },
    ("043c26409f3a2926bc6abde98ea1133c4da72a5229b6ba79c983471b08867396",
     "98e4faa8558d75cff6519366718ddab6d7ecfe77c2d609d1a87bd3f0f439c898"): {
        "code": "23G00025",
        "reason": "Tabelle tecniche: frasi ripartite diversamente tra colonne e separatori ('____', '|') presenti solo in una delle due rese",
    },
    ("422483e4effcfb9026d5056f67830db2d3c4b07a0513ab5798e93cd856b43b07",
     "3f38a7319873230e1d85aebb99d275bd278fae95affcdb3d58d738a1d4f11b90"): {
        "code": "23G00095",
        "reason": "L'allegato delle modifiche in sede di conversione e' reso come testo in M (324 righe); il fac-simile ne riporta solo l'intestazione",
    },
    ("889ee3e9906d4801a6cafe2252c5a5a94831f0953ecd6b4b00344c20c367db97",
     "6387a1ce33277657447b0b9cd4257b4a404e89c1d9af2e7fe28b9ff70e9c16eb"): {
        "code": "23G00172",
        "reason": "L'allegato delle modifiche e' reso come testo in M (272 righe); avvertenze e formule con divisione di righe diversa",
    },
    ("9c2056b07c51890878c5e4770c813c5ad7ae6b7e2f771b01898083c5cfffeee8",
     "71ba538f824d87c46b0453dbb8bb7fe49d694bf825d0855a44c032b8bcf816a6"): {
        "code": "24G00067",
        "reason": "La resa M aggiunge un comma citato per esteso (art. 68 D.Lgs. 208/2021) assente dal fac-simile",
    },
    ("d622be4574358e5f2f6995f9bd3eac33dcc29b248fcb9d840fdc8dce498678f1",
     "37c501e366dbe6d089176f643fe5410470767554c8d27681f05df46a0957fcc4"): {
        "code": "24G00157",
        "reason": "Il fac-simile impagina il testo delle modifiche su righe brevi (6000+ righe); la resa M su righe piene (9 righe di differenza)",
    },
    ("7574cd763a984ead3ccbc5d2fcf969f65c88edb44460aea53f2107721e54669c",
     "8c61e4958bb34314e34b11bb846c0c037bf67a36999a0391ab0b0f938b187747"): {
        "code": "24G00231",
        "reason": "Il fac-simile contiene per esteso allegati e tabellati (1465 righe); la resa M-init solo la parte iniziale (10 righe)",
    },
    ("fa416c49b5e0b3dd1ef2685ce6f4bc8f154b694fbd81c80a4aec9f26409100b7",
     "1f5ca35651346d3a9f2c45d823f970a9d6821ff2548b445a18281795d48ed967"): {
        "code": "25G00085",
        "reason": "Numera del comma ('2.') presente solo nella resa M",
    },
    ("ec114caafdca68b5ad759c595f38ed7bfce1b8e1cce02346ffaf5eb73413b2fa",
     "2d151b614b866adb100fa6f9dcb98f6d1dbba2ecd7a37f5a2d94841790679c66"): {
        "code": "25G00149",
        "reason": "La resa M aggiunge ancoraggi HTML e intestazioni 'Art. N' per ogni articolo dell'allegato assenti dal fac-simile",
    },
    ("6b287c7ac05292785928f72509aa7fa4003dee43957924054a19bc6cf2a0929a",
     "f1777c572c694ac964edcc6adffff7bfec6bc005f103a616f7f29880ad847a81"): {
        "code": "25G00212",
        "reason": "Entita' HTML '&amp;' non decodificata nella resa M ('&AMP;' al posto di '&')",
    },
    ("94c273a8690009af01ef2ec3cbef2ae121b01baba4370845977451b91d84398d",
     "996991849d75d089a557f36860ba4453e21559de45f3ee063c31bbeb802fb64a"): {
        "code": "26G00131",
        "reason": "Gli allegati A/C/D (TUIR, D.P.R. 917/1986) sono in formato grafico nel fac-simile; la resa M li riporta come testo (5100+ righe con ancoraggi HTML)",
    },
    ("f41de7af2f202c27d6bbf0de4ba6d28e5d62d84801ff2e0702ccdf4dc14be96e",
     "5d8c669fb2e1394b4c943f279b75c18b385eb7c573d6a08fe61bb7a0e9d0fd34"): {
        "code": "26G00160",
        "reason": "Parte di provvedimento in formato grafico nel fac-simile; la resa M riporta formula di promulgazione e testo esteso in ordine diverso (4100+ righe)",
    },
}


def reviewed_exception(original: str, multi: str, today: date) -> dict[str, str] | None:
    """The reviewed exception for this pair of source digests, if not expired."""
    entry = REVIEWED_EXCEPTIONS.get((original, multi))
    if entry is not None and ("expires" not in entry or entry["expires"] >= today.isoformat()):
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


def _penal_body_digests(body: str) -> set[str]:
    """Accepted archive digests for a reviewed Penal Code direct export.

    On 29 December 2026 Normattiva fixed the attachment wrapper heading of
    Art. 609-nonies in direct AKN exports from ``Codice Penale-art. 609 novies``
    to ``Codice Penale-art. 609 nonies`` (matching ``Art. 609-nonies.`` in the
    article body). Archive ZIPs predating that refresh still carry ``novies``,
    so accept either exact spelling when comparing a direct export against
    archive rows.
    """
    digests = {_digest(body)}
    old = '<a id="art-609-novies" data-akn-name="article"></a>\n## Art. 609 novies'
    new = '<a id="art-609-nonies" data-akn-name="article"></a>\n## Art. 609 nonies'
    if body.count(new) == 1 and old not in body:
        digests.add(_digest(body.replace(new, old, 1)))
    elif body.count(old) == 1 and new not in body:
        digests.add(_digest(body.replace(old, new, 1)))
    return digests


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
        active[idx][3] not in _penal_body_digests(september)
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
        if current_digest not in _penal_body_digests(last):
            raise QualityGateError("Conflicting dated exports for the Penal Code")
    else:
        consolidated_405 = read("2026-12-10")
        if (
            before_note_405(consolidated_405) != annotated
            or active[idx + 2][3] not in _penal_body_digests(annotated)
            or active[idx + 3][3] not in _penal_body_digests(consolidated_405)
        ):
            raise QualityGateError("Conflicting dated exports for the Penal Code")
        if idx + 4 == len(active):
            if read(until) != consolidated_405 or current_digest not in (
                _penal_body_digests(last) | _penal_body_digests(consolidated_405)
            ):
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


# Every dated arbitration is checked against the exact reviewed inputs. One
# digest per act covers the sorted (directional overlap_digest, direct XML
# SHA-256) pairs, including multiplicity. Neither a changed XML/body nor a
# new disagreement can be authorized by a matching passage or a cached vote.
DIRECT_OVERLAPS: dict[str, set[str]] = {
    "001G0210": {"dc446a156296bbd2d5c4d484623289bfea55ed3917fb718ef81d094656c986f6"},
    "001G0293": {"58b16302f9ca3647362bb80d6e64dfecc0b6d41dfcb73c25ac63e67454b01866"},
    "001G0429": {"c4a44866a840e19eaaaad0f099090736e0cbb01a11ff42cb6a875da35529784d"},
    "002G0139": {"b1d3c5b49409d325efad3fc673d66dc1bd9a4d3f3b0cb56805efcc6179e1a481"},
    "004G0041": {"6e1826aa714a9230960905a2d589c8b142b68732dc1f63eb2e8a301ed769b578"},
    "005G0233": {"0fe3131bcd2e79bc83392ed0e980522ee443f9003b427c4f7bd1b0ee27126642"},
    "005G0244": {  # Re-export verified on 28 December 2026.
        "881cec5df417699f84efcdff9dbc46044cb81167ba76a4f4543451af67d251f4",
        "6d1c21609125945ae394d40853cd1ad8703b2a13aecdfe906b44723c35f6556b",
    },
    "005G0246": {"4835f4c70f530930edb37e70be7981b4f1e01b112ee212bd2cd5dffceb802ff4"},
    "006G0171": {"e62761af11e3ac3fb16ce969d5dfbb7f49ddc497000895acf482b81960aa6598"},
    "006G0178": {"f4d22902fef046e3f6658b48d82b5e9e767014d98a05c89391d80ad9c20a1f7b"},
    "006G0237": {"cfc6439a04fdcec3c55c701d255bf249b9443485b0ac57acd839283dafd21b93"},
    "007X0246": {"3a6707f66e74e7037d363df2f7f22cf2e5cf25c46555d9b033c8051489f78d20"},
    "008G0044": {"7379ec4cfe27a34258bfee6032b5925dd4b36710adacb5d86da9f7b5f0631d8c"},
    "008G0104": {"be1a49782d31104d191b895bee624dee3cd20ef20ee0861a307a7a770686e469"},
    "010G0027": {"7e521070f19a1a6db5445b2881f490d472232879650ae8f11218f75ae127c427"},
    "010G0057": {"c33ea0bdd36d0fd982c81be9b955da4096a950d69db2c2bd9d52a0f67414ae67"},
    "010G0089": {"a0213060cc55c0e03f19d93810965b40e5f62cb7c2f3c62d0a7ad2b354bb3a4b"},
    "010G0170": {"baef70c8f9bce77499e3a45e539e6d71886afc35cab1e3452cf701879f1f945c"},
    "011G0067": {"422e97069b6418175a70a6a5088514dfe4599566f3c602c0cd52fd16558f2b07"},
    "011G0160": {"0ec7adf2550ff3379626de3fbba7e352f8998b7c349370c11f5974e11407cc06"},
    "011G0201": {"4c475588ee91e48ff85db6f6eaf7781e8e10c734d4651fad3300886bc1ca6011"},
    "042U0262": {"5f57ec1295db72f40ee4c7288cd42522e31dd3bfee09f6414ce9866ae263d048"},
    "057U0003": {"152c21120a72585dbd3706b0dc037c4f980ebaa8da1c705a5cf24a8209d51e5c"},
    "065U1124": {"b52dc0df6d53203bd742773e5364b97628c1cd87f5445ae6907040491e2ba2c2"},
    "086U0131": {"eb2e88cd55a9bd8974f3124ca72837485cb43c8ebf410fb88cbdc0fc327d0d0c"},
    "086U0917": {"43b303e3ab5e6a6eccfb77e1ec95dca65195d55459df6bce29ac355307d5d0d0"},
    "088G0492": {"7b9f33a036d16f46907e8e866677dada990c0a6fa8655a2401fd00d76dcb0570"},
    "090G0384": {"5d74113448ccb078989e41a5ac8551cdd13956f46d717d653ecbbdeaefd1cc80"},
    "090G0385": {"7cd1f947befbaae6fb8971948f476b4a24d7e5052e3b3de8ca50760005d44a4e"},
    "092G0306": {"f97347881383d7944ce589dd3b3fed874f14ae585bbf6e5ccf367e99dc1e4f6b"},
    "092G0549": {"e0714274cd5a6202d7cc41dfafd984656e422e1c1ddc7b5834039b3c40b94e99"},
    "093G0006": {"b26c512ad3186f6ca0ceaf99a2629272a5b29fe66da0f1f36c2330a825c9e84f"},
    "099G0118": {"f5be737cb1f200c0cecb09e35fc321d07d684c6a51ecd9102e2f7a0f53dde3f4"},
    "099G0372": {"bd681ee29c40c7f8f246bc8b7f0c0ae536115f62ca50de1e13b744d4d42a0641"},
    "14G00113": {"acc63f2ea10f51a88b660dbae7b8db08c1a8e1bcc3a87ab4e2e1af66cf2eb654"},
    "15G00195": {"c46fd7923de3daa07bdcb49b1606bf1984068a020b7dacec5262cb4214b94523"},
    "17G00129": {"37e7b9be527036549af21769c98aa4117a637825995fc1cbac10bcd3ab733cb4"},
    "18G00011": {"25473564a8c43a8d374d7a6ae724272e834854521c23df0b43fd9010010b30ac"},
    "21G00214": {"f76a6f9c1f97034efc47ab8d08740fe289bbd454cf649460f8f2cbf8dd50a292"},
    "22G00159": {"a019e93ebe4d1a88d3f2aa418fd589bd10115f94b5853e75e313ff14b23663a8"},
    "23G00044": {"6a5dedc3b723c42794329e312c95f86f5d820f756560c3818c157c8f7a223531"},
}


OVERLAP_EXCEPTIONS: dict[str, OverlapException] = {
    # 072U0637, 1972-11-11. Il riferimento all’art. 36 è nel testo originale a pagina 18.
    "fed1bb9eef92095db7b3cd16f4872e1270cb005b27bf453ccca2ec6336a853cc": OverlapException(
        None, "L’art. 33 rinvia all’art. 36 nella Gazzetta Ufficiale.",
        "https://www.gazzettaufficiale.it/eli/gu/1972/11/11/292/so/2/sg/pdf#page=18",
        "5f76d5cf0dcb3d0826cd583e5cc66aff8afe7db096437bd2757ad68a9258dd5a",
    ),
}

# Audited on 13 December 2026 against the pinned rows of the overlapping
# collections. For each dated edition the reason names the verified difference
# and the neighbouring version on which the two collections agree, which decides
# the rendition of the same day between the two editions.

_DPCM_008G0098 = OverlapException(
    None,
    "La resa DPCM mantiene il testo sostituito dal D.P.C.M. 222/2025 con una sola annotazione "
    "di modifica; la resa Regolamenti ministeriali riporta il testo in vigore.",
)

_TU_OMESSE_LETTERE = OverlapException(
    None,
    "La resa Testi Unici omette le lettere dei commi e le note (115); la resa DPR le conserva, "
    "come la versione concorde delle due raccolte del 2 agosto 2025.",
)

_DPR_OMESSE_249 = OverlapException(
    None,
    "La resa DPR omette le nove annotazioni (249) del D.Lgs. 148/2026, in vigore il 12 agosto "
    "2026; la resa Testi Unici le riporta, come la versione concorde del 27 agosto 2026.",
)

_DPR_OMESSA_RESIDENZA = OverlapException(
    None,
    "La resa DPR omette la definizione della residenza delle societa'; la resa Testi Unici "
    "coincide con la versione concorde delle due raccolte del 27 agosto 2026.",
)

_LD_6BIS = OverlapException(
    None,
    "La resa Leggi delega colloca il comma 6-bis dentro il comma 6 dell'art. 13 e rende "
    "l'annotazione dell'art. 5 del D.Lgs. 87/2024 in forma diversa; le rese Decreti Legislativi "
    "e Testi Unici coincidono con la versione concorde del 1 gennaio 2025.",
)

_DL_OMESSO_34BIS = OverlapException(
    None,
    "La resa Decreti Legislativi omette il comma 1 abrogato dell'art. 34-bis e la nota (52), e "
    "aggiunge la prefazione; le rese Codici e Leggi delega coincidono con le versioni seguenti, "
    "anch'esse sprovviste di prefazione.",
)

_DL_OMESSO_18BIS = OverlapException(
    None,
    "La resa Decreti Legislativi omette il comma 1 abrogato dell'art. 18-bis e aggiunge "
    "prefazione e nota sul D.Lgs. 32/2001; la resa Leggi delega coincide con la versione "
    "concorde del 12 gennaio 2025.",
)

_000G0112_LETTERE = OverlapException(
    None,
    "La resa Decreti Legislativi omette la lettera a) dell'art. 12, il comma 1 abrogato "
    "dell'art. 12-ter e le lettere dell'art. 13; la resa Leggi delega coincide con la versione "
    "concorde del 1 gennaio 2025.",
)

_005G0232_FERMO = OverlapException(
    None,
    "La resa Codici e' ferma alla revisione precedente: omette la Sezione II-bis e le "
    "annotazioni di abrogazione del D.Lgs. 212/2025; la resa Decreti Legislativi coincide con "
    "la versione concorde del 24 marzo 2026.",
)

_005G0233_LETTERE = OverlapException(
    None,
    "La resa Decreti Legislativi omette le lettere dei commi; la resa Codici coincide con la "
    "versione concorde del 15 agosto 2025.",
)

_005G0233_ABROGATO = OverlapException(
    None,
    "La resa Codici contrassegna come abrogato l'art. 120-quinquies e omette le note (83); la "
    "resa Decreti Legislativi coincide con la versione concorde del 7 aprile 2026.",
)

_006G0171_LETTERE = OverlapException(
    None,
    "Le rese Codici e Decreti Legislativi omettono le lettere dei commi (artt. 22, 26, "
    "206-sexies e 219-bis); la resa Leggi delega coincide con la versione concorde del 9 agosto "
    "2025.",
)

_LD_PUNTO_E_VIRGOLA = OverlapException(
    None,
    "La resa Leggi delega omette il punto e virgola dopo «e successive modificazioni» (art. "
    "318-octies); Codici e Decreti Legislativi lo conservano, come le versioni seguenti.",
)

_LD_008G0104 = OverlapException(
    None,
    "La resa Decreti Legislativi mantiene la numerazione «l.» e le lettere dell'art. 247 che la "
    "versione concorde del 31 ottobre 2025 non ha; la resa Leggi delega coincide con essa.",
)

_LD_ENTITA_011G = OverlapException(
    None,
    "La resa Leggi delega lascia «&amp;» non decodificato nell'indirizzo della nota (111); la "
    "resa Decreti Legislativi lo decodifica.",
)

_20G00065_VECCHIE = OverlapException(
    None,
    "Le rese Atti di recepimento e Decreti Legislativi reintroducono la definizione «impianto "
    "di produzione di elettricita'», assente dal 1 gennaio 2026, e annotazioni senza rinvio; la "
    "resa Leggi delega coincide con le versioni concordi del 1 gennaio e del 23 maggio 2026.",
)

_DL_OMESSO_ART2 = OverlapException(
    None,
    "La resa Decreti Legislativi omette il comma 4 dell'art. 2, abrogato; le rese Atti di "
    "recepimento e Leggi delega lo conservano.",
)

_LD_PUNTO_21G = OverlapException(
    None,
    "La resa Leggi delega pone un punto dopo il marchio di abrogazione dell'Allegato VIII; le "
    "rese Atti di recepimento e Decreti Legislativi coincidono con le versioni successive.",
)

_LD_TITOLO_221 = OverlapException(
    None,
    "La resa Leggi delega scinde il titolo dell'art. 221; Codici e Decreti Legislativi lo "
    "mantengono unito, come le versioni successive.",
)

_LD_NUMERI_23G = OverlapException(
    None,
    "La resa Leggi delega omette i numeri dei commi dell'art. 34; Codici e Decreti Legislativi "
    "li conservano.",
)

_RD_OMESSO_336A = OverlapException(
    None,
    "La resa Regi decreti omette l'aggiornamento (336a) sul saggio degli interessi legali "
    "(decreto 10 dicembre 2024); la resa Codici lo riporta.",
)

_RD_COMMA_299 = OverlapException(
    None,
    "La resa Regi decreti conserva il comma 3 dell'art. 299 cod. civ. nella redazione "
    "precedente; la resa Codici coincide con la versione concorde del 19 novembre 2026.",
)

_RD_ART_1159BIS = OverlapException(
    None,
    "La resa Regi decreti V (2026-12-30) coincide con l'esportazione diretta e corregge "
    "l'intestazione ripetuta 'Art. 1159.' -> 'Art. 1159-bis.' sotto '## Art. 1159 bis' "
    "ancora presente in Codici-M.",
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
    # 042U0262, 2025-07-03 al 2026-04-29 e 2026-12-30.
    "4c4b8c70f32cc33e38f5d922ae43442482175595cb44769cfb2e97174e7160dc": _RD_OMESSO_336A,
    "bce3a8376ad9e63bf7e01235360842f65de1e8ca83246c57576d6162da4a3e69": _RD_OMESSO_336A,
    "070a3ebac8b4f9a7d613eb2587f7c6887b39d6e83cb26a6d66777d09d5569f90": _RD_OMESSO_336A,
    "336b6443b01130469548b3269835c0dc5e98ea0f51da4aee4c6b72bf2a286a53": _RD_COMMA_299,
    "8351f20fdf5c57e26c2091bd5a4ba77c18f13d7099647ddde17ab3d19122e3c8": _RD_ART_1159BIS,
})

# Temporary digest-pinned, expiring baseline overrides for pre-history-sync
# snapshots. Empty after the 2026-12-14 verified snapshot published to main.
BASELINE_EXCEPTIONS: dict[tuple[str, str, str], BaselineException] = {}
