"""Resolve Akoma Ntoso <ref> hrefs to relative corpus links or Normattiva URLs."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Literal, overload

NORMATTIVA_URI_RES = "https://www.normattiva.it/uri-res/N2Ls"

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


def _encode_href(href: str) -> str:
    return "".join(_HREF_ENCODE.get(c, c) for c in href)


@dataclass(frozen=True)
class RefContext:
    urn_index: dict[str, str]
    source_repo_path: str


def _camel_to_dots(value: str) -> str:
    value = re.sub(r"([a-z0-9])([A-Z])", r"\1.\2", value)
    return value.lower()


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
    source_dir = os.path.dirname(source_repo_path)
    target_dir, basename = os.path.split(target_repo_path)
    if source_dir == target_dir and basename not in {"", ".", ".."}:
        return _encode_href(basename)
    start = source_dir or "."
    rel = os.path.relpath(target_repo_path, start=start).replace(os.sep, "/")
    return _encode_href(rel)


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
    href: str, label: str, ctx: RefContext, *, with_kind: Literal[True]
) -> tuple[str, str]: ...


@overload
def resolve_ref(
    href: str, label: str, ctx: RefContext, *, with_kind: Literal[False] = False
) -> str: ...


def resolve_ref(
    href: str, label: str, ctx: RefContext, *, with_kind: bool = False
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
    if target:
        link = _relative_link(ctx.source_repo_path, target)
        if fragment:
            stable_fragment = re.sub(r"[^a-z0-9]+", "-", fragment.lower()).strip("-")
            link = f"{link}#{_encode_href(stable_fragment)}"
        rendered = f"[{label}]({link})"
        return (rendered, "internal") if with_kind else rendered

    rendered = f"[{label}]({_normattiva_url(lookup_urn, fragment)})"
    kind = "external" if lookup_urn else "unresolved"
    return (rendered, kind) if with_kind else rendered
