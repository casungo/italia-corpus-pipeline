"""Resolve Akoma Ntoso <ref> hrefs to relative corpus links or Normattiva URLs."""

from __future__ import annotations

import os
import re
import sqlite3
from collections import Counter
from collections.abc import Iterable
from contextlib import closing
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal, overload

NORMATTIVA_URI_RES = "https://www.normattiva.it/uri-res/N2Ls"
EURLEX_TXT_URL_TEMPLATE = "https://eur-lex.europa.eu/legal-content/IT/TXT/?uri=CELEX:{celex}"

# Risoluzione di forme alias: gli atti citano URN con tipi "amichevoli" o segmenti mancanti
# (es. codice.civile:1942-03-16;262 per l'atto catalogato come regio.decreto:1942-03-16;262).
# La parte invariante di ogni forma e' la coda "data;numero": render_candidates registra le
# code del corpus sotto questo prefisso e resolve_ref ci ripiega quando l'URN esatto manca.
URN_ALIAS_PREFIX = "urn:nir:alias:"

_HREF_ENCODE: dict[str, str] = {
    " ": "%20",
    "(": "%28",
    ")": "%29",
    "[": "%5B",
    "]": "%5D",
    "#": "%23",
    '"': "%22",
    "<": "%3C",
    ">": "%3E",
    "\\": "%5C",
}


_HREF_TRANSLATE = str.maketrans(_HREF_ENCODE)
_CAMEL_TO_DOTS = re.compile(r"([a-z0-9])([A-Z])")
_FRAGMENT_CLEAN = re.compile(r"[^a-z0-9]+")
_LATIN_ORDINAL = re.compile(
    r"(\d+)(bis|ter|quater|quinquies|sexies|septies|octies|novies|decies|"
    r"undecies|duodecies|terdecies|quaterdecies|quinquiesdecies)\b"
)
_EU_NIR_URN = re.compile(
    r"^urn:nir:eu:(direttiva|regolamento|decisione)(?:\.ue|\.ce|\.cee)?:"
    r"(\d{4})(?:-\d{2}-\d{2})?;(\d+)$",
    re.IGNORECASE,
)
_EU_DOC_CODES = {"direttiva": "L", "regolamento": "R", "decisione": "D"}
_STANDARD_NIR_URN = re.compile(
    r"^urn:nir:[a-z0-9][a-z0-9._-]*:[a-z0-9][a-z0-9._-]*:\d{4}(?:-\d{2}(?:-\d{2})?)?;[^;\s]+$",
    re.IGNORECASE,
)
_TRAILING_DOT_AUTHORITY = re.compile(r"^urn:nir:[^:]*\.:", re.IGNORECASE)
_UNQUALIFIED_REGOLAMENTO = re.compile(r"^urn:nir:([^:]+):regolamento:", re.IGNORECASE)
_UNQUALIFIED_DELIBERA = re.compile(r"^urn:nir:([^:]+):delibera:", re.IGNORECASE)


def normalize_fragment(fragment: str) -> str:
    """Normalize an AKN/NIR fragment ID so article and sub-article anchors align."""
    slug = _FRAGMENT_CLEAN.sub("-", fragment.lower()).strip("-")
    return _LATIN_ORDINAL.sub(r"\1-\2", slug)


def urn_nir_eu_to_celex(urn: str) -> str | None:
    """Map an EU urn:nir reference (e.g. direttiva.ue:2014;24) to its CELEX ID."""
    match = _EU_NIR_URN.match(urn)
    if not match:
        return None
    kind, year, number = match.groups()
    code = _EU_DOC_CODES[kind.lower()]
    if len(number) > 4:
        return None
    return f"3{year}{code}{int(number):04d}"


def _encode_href(href: str) -> str:
    return href.translate(_HREF_TRANSLATE)


@dataclass(frozen=True)
class RefContext:
    urn_index: dict[str, str]
    source_repo_path: str


@lru_cache(maxsize=256)
def _camel_to_dots(value: str) -> str:
    return _CAMEL_TO_DOTS.sub(r"\1.\2", value).lower()


def href_to_urn(href: str) -> str | None:
    """Map an href (urn:nir or /akn/...) to a urn:nir identifier for index lookup."""
    return _path_to_urn(href.partition("#")[0])


def _path_to_urn(path: str) -> str | None:
    if path.startswith("urn:nir:"):
        return path
    if not path.startswith("/akn/"):
        return None

    parts = path.strip("/").split("/")
    if len(parts) < 7 or parts[:3] != ["akn", "it", "act"]:
        return None

    act_type, authority, date, number = parts[3], parts[4], parts[5], parts[6]
    urn_type = _camel_to_dots(act_type)
    urn_authority = authority.lower().replace("_", ".")
    return f"urn:nir:{urn_authority}:{urn_type}:{date};{number}"


def _relative_link(source_repo_path: str, target_repo_path: str) -> str:
    if (
        source_repo_path.startswith("atti/")
        and target_repo_path.startswith("atti/")
        and "/" not in source_repo_path[5:]
        and "/" not in target_repo_path[5:]
    ):
        basename = target_repo_path[5:]
        if basename not in {"", ".", ".."}:
            return basename.translate(_HREF_TRANSLATE)
    source_dir = os.path.dirname(source_repo_path)
    target_dir, basename = os.path.split(target_repo_path)
    if source_dir == target_dir and basename not in {"", ".", ".."}:
        return basename.translate(_HREF_TRANSLATE)
    start = source_dir or "."
    rel = os.path.relpath(target_repo_path, start=start).replace(os.sep, "/")
    return rel.translate(_HREF_TRANSLATE)


def normattiva_url(href: str) -> str:
    """Build a Normattiva uri-res link for an unresolved reference."""
    path, _, fragment = href.partition("#")
    return _normattiva_url(_path_to_urn(path) or path, fragment)


def _normattiva_url(urn: str, fragment: str) -> str:
    url = f"{NORMATTIVA_URI_RES}?{urn}"
    if fragment:
        url = f"{url}#{fragment}"
    return url


@overload
def resolve_ref(
    href: str,
    label: str,
    ctx: RefContext,
    *,
    with_kind: Literal[True],
    normalize_ordinals: bool = True,
) -> tuple[str, str]: ...


@overload
def resolve_ref(
    href: str,
    label: str,
    ctx: RefContext,
    *,
    with_kind: Literal[False] = False,
    normalize_ordinals: bool = True,
) -> str: ...


def resolve_ref(
    href: str,
    label: str,
    ctx: RefContext,
    *,
    with_kind: bool = False,
    normalize_ordinals: bool = True,
) -> str | tuple[str, str]:
    """Convert a <ref> href to a markdown link."""
    if not href:
        return (label, "unresolved") if with_kind else label

    urn, _, fragment = href.partition("#")
    lookup_urn = _path_to_urn(urn) or urn
    target = ctx.urn_index.get(lookup_urn)
    if not target:
        tail = lookup_urn.rsplit(":", 1)[-1]
        target = ctx.urn_index.get(f"{URN_ALIAS_PREFIX}{tail}")
    if not target and (celex := urn_nir_eu_to_celex(lookup_urn)):
        target = ctx.urn_index.get(f"urn:eurlex:celex:{celex}")
    if target:
        if target.startswith(("https://", "http://")):
            link = f"{target}#{fragment}" if fragment else target
            rendered = f"[{label}]({link})"
            return (rendered, "external") if with_kind else rendered
        link = _relative_link(ctx.source_repo_path, target)
        if fragment:
            stable_fragment = (
                normalize_fragment(fragment)
                if normalize_ordinals
                else _FRAGMENT_CLEAN.sub("-", fragment.lower()).strip("-")
            )
            link = f"{link}#{stable_fragment}"
        rendered = f"[{label}]({link})"
        return (rendered, "internal") if with_kind else rendered

    rendered = f"[{label}]({_normattiva_url(lookup_urn, fragment)})"
    kind = "external" if lookup_urn else "unresolved"
    return (rendered, kind) if with_kind else rendered


def load_eurlex_urn_targets(
    eurlex_archive: Path,
    *,
    url_template: str = EURLEX_TXT_URL_TEMPLATE,
) -> dict[str, str]:
    """Load `urn:eurlex:celex:<CELEX> -> target` from a EUR-Lex archive in read-only mode."""
    db_path = eurlex_archive if eurlex_archive.is_file() else eurlex_archive / "archive.sqlite"
    if not db_path.is_file():
        raise FileNotFoundError(f"EUR-Lex archive database not found: {db_path}")
    uri = f"{db_path.resolve().as_uri()}?mode=ro"
    targets: dict[str, str] = {}
    with closing(sqlite3.connect(uri, uri=True)) as db:
        rows = db.execute(
            "SELECT celex, json_extract(record, '$.urn') FROM acts WHERE status = 'complete'"
        )
        for celex, raw_urn in rows:
            if not celex:
                continue
            urn = raw_urn or f"urn:eurlex:celex:{celex}"
            targets[urn] = url_template.format(celex=celex, urn=urn)
    return targets


def classify_malformed_urn(urn: str) -> str | None:
    """Classify malformed upstream Normattiva urn:nir references, or return None if well-formed."""
    if not urn or not urn.startswith("urn:nir:"):
        return None
    if "::" in urn:
        return "double_colon"
    lowered = urn.casefold()
    if ":ministero.:" in lowered:
        return "incomplete_ministero"
    if ":regione.:" in lowered:
        return "incomplete_regione"
    if _TRAILING_DOT_AUTHORITY.match(urn):
        return "incomplete_authority"
    if match := _UNQUALIFIED_REGOLAMENTO.match(urn):
        if match.group(1).casefold() != "eu":
            return "unqualified_regolamento"
    if _UNQUALIFIED_DELIBERA.match(urn):
        return "unqualified_delibera"
    if not _STANDARD_NIR_URN.match(urn):
        return "invalid_structure"
    return None


def diagnose_external_urns(
    urns: Iterable[str],
    *,
    sample_limit: int = 5,
) -> dict[str, Any]:
    """Summarize EU-resolvable and malformed external urn:nir references."""
    total = 0
    eu_resolvable = 0
    counts: Counter[str] = Counter()
    samples: dict[str, list[str]] = {}
    for raw in urns:
        urn = raw.partition("#")[0].strip()
        if not urn:
            continue
        total += 1
        if urn_nir_eu_to_celex(urn) is not None:
            eu_resolvable += 1
            continue
        category = classify_malformed_urn(urn)
        if category is None:
            continue
        counts[category] += 1
        bucket = samples.setdefault(category, [])
        if len(bucket) < sample_limit and urn not in bucket:
            bucket.append(urn)
    return {
        "total": total,
        "eu_resolvable": eu_resolvable,
        "malformed_total": sum(counts.values()),
        "by_category": dict(counts.most_common()),
        "samples": samples,
    }
