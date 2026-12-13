"""Reproducible corrections for the audited Normattiva Codici edition."""

from __future__ import annotations

import hashlib
import re
import sqlite3
import zlib
from collections.abc import Callable
from datetime import date

from .snapshot import QualityGateError

# Reviewed against the 12 December 2026 release. Never apply the corrections
# blindly to a refreshed archive or to another regulation with a similar title.
PENAL_MEMBER_SHA256 = "148ea8588fa905fc256ca81c44bf1938e684b576c1b0478608a1ed1241b132c8"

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
        "reason": "Il fac-simile duplica l'intestazione 'TITOLO I DISPOSIZIONI GENERALI' come riga di testo prima dell'ancora; colla di 26 caratteri oltre il tetto",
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
    if [v[0] for v in active[-3:]] != ["2026-09-30", *october] or len(
        {v[3] for v in active[-3:]}
    ) != 1:
        raise QualityGateError("Unexpected sequence of Penal Code versions")
    september = before_note_404(read("2026-10-22"))
    first = before_note_404(read(october[0]))
    last = before_note_404(read(october[1]))
    annotated = read("2026-11-18")
    if (
        active[-3][3] != _digest(september)
        or first != before_note_404(read("2026-10-30"))
        or _digest(last) != current_digest
        or last != before_note_404(annotated)
        or last != before_note_404(read("2026-11-17"))
        or annotated != read(until)
    ):
        raise QualityGateError("Conflicting dated exports for the Penal Code")

    # The 1970 export differs from the baseline in precisely one word. Carry
    # that reading forward only while the whole article is byte-identical.
    baseline = max(v for v in active if v[0] <= "1970-01-01")
    original = db.execute("SELECT markdown FROM versions WHERE rowid=?", (baseline[4],)).fetchone()
    body = zlib.decompress(original[0]).decode().split("\n---\n", 1)[1][:-1]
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
        member, urn, sha, blob = db.execute(
            "SELECT member,urn,source_sha256,markdown FROM versions WHERE rowid=?", (rowid,)
        ).fetchone()
        header = zlib.decompress(blob).decode().split("\n---\n", 1)[0]
        if source_day:
            member = f"{code}-{source_day}.xml"
            sha = evidence[member]
        if source_day == "2026-11-18":
            day, event = source_day, "nota editoriale"
        md = (header + "\n---\n" + text + "\n").encode()
        digest = hashlib.sha256(md).hexdigest()
        articles = text.count('data-akn-name="article"')
        if not articles:
            raise QualityGateError("No articles in reviewed text")
        archive = "direct" if source_day else "Codici-M+586"
        cursor = db.execute(
            "INSERT OR REPLACE INTO versions(archive,member,code,urn,day,event,articles,"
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
                zlib.compress(md, 1),
            ),
        )
        return (day, code, event, _digest(text), cursor.lastrowid, digest)

    changes = 0
    for i, version in enumerate(active):
        if not baseline[0] <= version[0] < "2026-04-08":
            continue
        blob = db.execute("SELECT markdown FROM versions WHERE rowid=?", (version[4],)).fetchone()[
            0
        ]
        text = zlib.decompress(blob).decode().split("\n---\n", 1)[1][:-1]
        if _article_586(text) != old:
            raise QualityGateError(f"Unexpected article 586 on {version[0]}")
        active[i] = reviewed(version, text.replace(old, new))
        changes += 1
    active[-2] = reviewed(active[-2], first, october[0])
    active[-1] = reviewed(active[-1], last, october[1])
    active.append(reviewed(active[-1], annotated, "2026-11-18"))
    return {
        "selected": "direct",
        "direct": evidence,
        "article_586_versions": changes,
        "restored_versions": list(october),
        "note_404_publication": "2026-11-18",
    }
