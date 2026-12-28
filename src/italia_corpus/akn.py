"""Akoma Ntoso metadata extraction and deterministic Markdown rendering."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date
from functools import lru_cache
import xml.etree.ElementTree as ET

from .refs import RefContext, normalize_fragment, resolve_ref

AKN_NS = "http://docs.oasis-open.org/legaldocml/ns/akn/3.0"
ELI_NS = "http://data.europa.eu/eli/ontology#"
NS = {"akn": AKN_NS, "eli": ELI_NS}
_DOCUMENT_TAGS = {f"{{{AKN_NS}}}act", f"{{{AKN_NS}}}doc"}
_ATTACHED_ARTICLE = re.compile(r"^(?P<title>.+)-(?P<gap>\s*)art\.\s*(?P<number>.+)$", re.IGNORECASE)
_PREFACE_ENTRY_RE = re.compile(
    r"Entrata in vigore [^:]*:\s*(\d{1,2})[-/](\d{1,2})[-/](\d{4})",
    re.IGNORECASE,
)
_SUB_PARA_EID = re.compile(r"__para_([a-z0-9-]+)", re.IGNORECASE)
_SUB_POINT_EID = re.compile(r"\.?__point_([a-z0-9-]+)", re.IGNORECASE)
_NUMBERED_CONTAINERS = frozenset({"paragraph", "point", "item", "subparagraph", "clause"})


@dataclass(frozen=True)
class AknFrontmatter:
    tipo: str | None
    numero: str | None
    data: str | None
    titolo: str | None
    urn: str | None
    codice_redazionale: str | None
    stato_atto: str
    versione_data: str | None
    entrata_in_vigore: str | None
    abrogazione_data: str | None
    fonte_versione: str
    data_pubblicazione: str | None = None
    fonte: str = "Normattiva"
    fonte_url: str | None = None
    acquisito_il: str | None = None

    @property
    def vigente(self) -> bool:
        """Deprecated act-level compatibility flag."""
        return self.stato_atto == "vigente"


@dataclass
class RenderStats:
    articles: int = 0
    internal_links: int = 0
    external_links: int = 0
    unresolved_links: int = 0
    unsupported_tags: set[str] = field(default_factory=set)
    article_intervals: list[dict[str, str | None]] = field(default_factory=list)


_LOCAL_CACHE: dict[str, str] = {}


def _local(tag: str) -> str:
    local = _LOCAL_CACHE.get(tag)
    if local is None:
        local = tag.rsplit("}", 1)[-1]
        _LOCAL_CACHE[tag] = local
    return local


def attached_article(
    el: ET.Element, *, historical: bool = False,
) -> tuple[str, str, bool] | None:
    """Return the anchor and label for Normattiva's one-doc-per-article layout."""
    if _local(el.tag) != "doc":
        return None
    name = el.get("name", "")
    if not historical and re.fullmatch(r"Tabelle|Allegato [0-9]+", name):
        body = el.find("akn:mainBody", NS)
        if body is not None and body.find(".//akn:article", NS) is None and _text(body):
            return f"art-{_slug(name)}", f"Art. {name}", True
    match = _ATTACHED_ARTICLE.match(name)
    if match:
        title, number = match.group("title", "number")
        derived = bool(match["gap"])
    elif name.endswith("-") and name.startswith("Allegato "):
        # A truncated attachment name is usable only with an explicit, standalone
        # article heading in its opening paragraph, never an inline citation.
        first = el.find("akn:mainBody/akn:paragraph/akn:content/akn:p", NS)
        if first is None:
            return None
        headings = re.findall(r"(?im)^[ \t]*Art\.[ \t]+(\d+)\.?[ \t]*$", first.text or "")
        if len(headings) != 1:
            return None
        title, number, derived = name[:-1], headings[0], True
    else:
        return None
    if (historical and derived) or el.find(f".//{{{AKN_NS}}}article") is not None:
        return None
    if derived and number.isdecimal():
        # A copied doc name sometimes repeats the preceding article's number.
        paragraph = el.find("akn:mainBody/akn:paragraph/akn:content/akn:p", NS)
        if paragraph is not None:
            heading = re.match(
                r"\s*Art(?:icolo|\.)[ \t]+(\d+)\.?[ \t]*(?:\n|$)", paragraph.text or "", re.I,
            )
            if heading:
                number = heading[1]
    anchor = f"art-{_slug(number)}"
    if not title.casefold().startswith("codice "):
        anchor = f"{_slug(title)}-{anchor}"
    return anchor, f"Art. {number}", derived


def _editorial_note(el: ET.Element) -> bool:
    # Some original exports encode the editorial notes as a spurious article.
    match = re.fullmatch(r"art_note-all'art\.-(\d+)", el.get("eId", ""))
    return bool(match and el.findtext(_NUM_TAG) == f"Art. note-all'art.-{match[1]}.")


def count_akn_articles(root: ET.Element) -> int:
    return sum(
        (_local(el.tag) == "article" and not _editorial_note(el)) or attached_article(el) is not None
        for el in root.iter()
    )


def _text(el: ET.Element | None) -> str | None:
    if el is None:
        return None
    text = "".join(el.itertext()).strip()
    return " ".join(text.split()) if text else None


def _find_one(root: ET.Element | None, path: str) -> ET.Element | None:
    return root.find(path, NS) if root is not None else None


def _event_date(meta: ET.Element | None, event_type: str) -> str | None:
    event = _find_one(meta, f"akn:lifecycle//akn:eventRef[@type='{event_type}']")
    return event.get("date") if event is not None else None


def _preface_entry_into_force(preface: ET.Element | None) -> str | None:
    """Extract ISO entry-into-force date from Normattiva's preface authorialNote."""
    if preface is None:
        return None
    for note in preface.findall(".//akn:authorialNote", NS):
        text = _text(note)
        if not text:
            continue
        match = _PREFACE_ENTRY_RE.search(text)
        if match:
            day, month, year = match.groups()
            iso = _iso_date(f"{year}-{int(month):02d}-{int(day):02d}")
            if iso:
                return iso
    return None


def _repeal_notice(document: ET.Element) -> bool:
    """Only explicit whole-act notices replacing every article establish repeal."""
    body = document.find("akn:body", NS)
    if body is None:
        return False
    notice = ""
    for article in body.iter(f"{{{AKN_NS}}}article"):
        paragraphs = article.findall("akn:paragraph", NS)
        if len(paragraphs) != 1:
            return False
        text = _text(paragraphs[0])
        if not text or not text.startswith("((") or (notice and notice != text):
            return False
        notice = text
    return bool(re.fullmatch(
        r"\(\((?:PROVVEDIMENTO ABROGATO DAL(?:LA)? [^()]+|"
        r"[^()]+ HA CONFERMATO L'ABROGAZIONE DEL PRESENTE PROVVEDIMENTO)\)\)", notice,
    ))


def extract_frontmatter(
    root: ET.Element, source_format: str = "V", *, historical: bool = False,
) -> AknFrontmatter:
    document = root
    if root.tag == f"{{{AKN_NS}}}akomaNtoso":
        document = next(
            (child for child in root if child.tag in _DOCUMENT_TAGS),
            root,
        )
    meta = _find_one(document, "akn:meta")
    if meta is None:
        meta = _find_one(root, ".//akn:meta")
    preface = _find_one(document, "akn:preface")
    if preface is None:
        preface = _find_one(root, ".//akn:preface")

    tipo = _text(_find_one(preface, ".//akn:docType"))
    numero = _text(_find_one(preface, ".//akn:docNumber"))
    doc_date = _find_one(preface, ".//akn:docDate")
    data = _iso_date(doc_date.get("date")) if doc_date is not None else None
    titolo = _text(_find_one(preface, ".//akn:docTitle"))
    identification = _find_one(meta, "akn:identification")
    proprietary = _find_one(meta, "akn:proprietary")
    urn_el = _find_one(identification, ".//akn:FRBRalias[@name='urn:nir']")
    urn = urn_el.get("value") if urn_el is not None else None
    codice_redazionale = _text(_find_one(proprietary, ".//eli:id_local"))
    entrata = _event_date(meta, "entryIntoForce")
    if entrata is None and not historical:
        entrata = _preface_entry_into_force(preface)
    abrogazione = _event_date(meta, "repeal")
    versione_el = _find_one(identification, "akn:FRBRExpression/akn:FRBRdate")
    if versione_el is None:
        versione_el = _find_one(identification, "akn:FRBRexpression/akn:FRBRdate")
    versione = _iso_date(versione_el.get("date")) if versione_el is not None else None
    reference_date = versione
    if abrogazione and reference_date and abrogazione <= reference_date:
        stato = "abrogato"
    elif entrata and reference_date and entrata > reference_date:
        stato = "futuro"
    elif source_format.upper() == "V":
        stato = "abrogato" if not historical and _repeal_notice(document) else "vigente"
    else:
        stato = "ignoto"
    fonte = {"V": "vigente", "O": "originale", "M": "multivigente"}.get(
        source_format.upper(), "ignoto"
    )
    def eli_value(name: str) -> str | None:
        return _text(_find_one(proprietary, f".//eli:{name}"))

    publication = _find_one(meta, "akn:publication")
    return AknFrontmatter(
        tipo, numero, data, titolo, urn, codice_redazionale, stato, versione,
        entrata, abrogazione, fonte,
        eli_value("date_publication") or (publication.get("date") if publication is not None else None),
        eli_value("publisher") or "Normattiva", eli_value("source_url"),
        eli_value("date_acquired"),
    )


def format_frontmatter(fm: AknFrontmatter) -> str:
    values: list[tuple[str, str | bool | None]] = [
        ("schema_version", "4"), ("tipo", fm.tipo), ("numero", fm.numero),
        ("data", fm.data), ("titolo", fm.titolo), ("urn", fm.urn),
        ("codice_redazionale", fm.codice_redazionale),
        ("stato_atto", fm.stato_atto), ("versione_data", fm.versione_data),
        ("entrata_in_vigore", fm.entrata_in_vigore),
        ("abrogazione_data", fm.abrogazione_data),
        ("fonte_versione", fm.fonte_versione), ("vigente", fm.vigente),
        ("data_pubblicazione", fm.data_pubblicazione), ("fonte", fm.fonte),
        ("fonte_url", fm.fonte_url), ("acquisito_il", fm.acquisito_il),
    ]
    lines = ["---"]
    for key, value in values:
        if value is None:
            lines.append(f"{key}: null")
        elif isinstance(value, bool):
            lines.append(f"{key}: {'true' if value else 'false'}")
        elif key == "titolo":
            escaped = value.replace("\\", "\\\\").replace('"', '\\"')
            lines.append(f'{key}: "{escaped}"')
        else:
            lines.append(f"{key}: {value}")
    return "\n".join(lines + ["---", ""])


_SLUG_CLEAN = re.compile(r"[^a-z0-9]+")
_ISO_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_META_TAG = f"{{{AKN_NS}}}meta"
_LIFECYCLE_TAG = f"{{{AKN_NS}}}lifecycle"
_TEMPORAL_DATA_TAG = f"{{{AKN_NS}}}temporalData"
_EVENT_REF_TAG = f"{{{AKN_NS}}}eventRef"
_TIME_INTERVAL_TAG = f"{{{AKN_NS}}}timeInterval"


@lru_cache(maxsize=4096)
def _slug(value: str) -> str:
    value = value.lower().replace("°", "")
    return _SLUG_CLEAN.sub("-", value).strip("-") or "x"


def _sub_anchor(eid: str) -> str | None:
    """Map Normattiva paragraph/point eIds (art_1__para_2.__point_a) to ref fragments (art-1-com2-leta)."""
    if "__para_" not in eid and "__point_" not in eid:
        return None
    mapped = _SUB_PARA_EID.sub(lambda m: f"-com{m.group(1)}", eid)
    mapped = _SUB_POINT_EID.sub(
        lambda m: f"-num{m.group(1)}" if m.group(1)[0].isdigit() else f"-let{m.group(1)}",
        mapped,
    )
    return normalize_fragment(mapped) or None


def _anchor(el: ET.Element, ancestors: tuple[str, ...], *, normalize_ordinals: bool = False) -> str:
    eid = el.get("eId") or el.get("id")
    if eid:
        raw = eid.replace("__", "-")
        return normalize_fragment(raw) if normalize_ordinals else _slug(raw)
    num = _text(el.find(_NUM_TAG)) or str(len(ancestors) + 1)
    names = {"article": "art", "paragraph": "comma", "point": "punto", "item": "item"}
    local = _LOCAL_CACHE.get(el.tag) or _local(el.tag)
    slug = _slug(num)
    if normalize_ordinals:
        slug = normalize_fragment(slug)
    return "-".join((*ancestors, names.get(local, local), slug))


_ATTACHMENTS_TAG = f"{{{AKN_NS}}}attachments"


def _temporal_intervals(
    root: ET.Element, document: ET.Element | None = None,
) -> dict[str, tuple[str | None, str | None]]:
    target = document if document is not None else root
    metas: list[ET.Element] = []
    if (meta := target.find(_META_TAG)) is not None:
        metas.append(meta)
    elif target is not root and (meta := root.find(_META_TAG)) is not None:
        metas.append(meta)
    else:
        metas.extend(root.iter(_META_TAG))
    if metas and (attachments := target.find(_ATTACHMENTS_TAG)) is not None:
        metas.extend(attachments.iter(_META_TAG))
    if not metas:
        return {}
    events: dict[str, str | None] = {}
    intervals: dict[str, tuple[str | None, str | None]] = {}
    for meta in metas:
        lifecycle = meta.find(_LIFECYCLE_TAG)
        if lifecycle is not None:
            for event in lifecycle.iter(_EVENT_REF_TAG):
                events[(event.get("eId") or event.get("id") or "").lstrip("#")] = event.get("date")
    for meta in metas:
        temporal = meta.find(_TEMPORAL_DATA_TAG)
        if temporal is not None:
            for interval in temporal.iter(_TIME_INTERVAL_TAG):
                identifier = (interval.get("eId") or interval.get("id") or "").lstrip("#")
                start = (interval.get("start") or "").lstrip("#")
                end = (interval.get("end") or "").lstrip("#")
                if identifier:
                    intervals[identifier] = (
                        _iso_date(events.get(start, start)),
                        _iso_date(events.get(end, end)),
                    )
    return intervals


@lru_cache(maxsize=8192)
def _iso_date(value: str | None) -> str | None:
    if not value or not _ISO_DATE_RE.fullmatch(value):
        return None
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError:
        return None


def _validity(el: ET.Element, intervals: dict[str, tuple[str | None, str | None]]) -> tuple[str | None, str | None]:
    period = (el.get("period") or "").lstrip("#")
    if period in intervals:
        return intervals[period]
    return (
        _iso_date(el.get("start") or el.get("periodStart")),
        _iso_date(el.get("end") or el.get("periodEnd")),
    )


def _anchor_tag(anchor: str, valid_from: str | None, valid_to: str | None,
                element_name: str, *, derived: bool = False) -> str:
    attributes = [f'id="{anchor}"']
    if element_name == "article":
        attributes.append('data-akn-name="article"')
    if derived:
        attributes.append('data-derived="true"')
    if valid_from:
        attributes.append(f'data-valid-from="{valid_from}"')
    if valid_to:
        attributes.append(f'data-valid-to="{valid_to}"')
    return f"<a {' '.join(attributes)}></a>"


_CONTAINERS = {
    "akomaNtoso", "act", "doc", "body", "preamble", "conclusions", "mainBody",
    "component", "components", "attachment", "attachments", "container",
    "content", "intro", "wrapUp", "blockList", "list", "item", "point",
    "paragraph", "subparagraph", "clause", "quotedStructure", "mod",
    "citation", "citations", "formula", "recital", "recitals", "authorialNote",
}
_HEADINGS = {"article", "section", "chapter", "part", "division", "title", "subtitle", "book", "tome"}
_INLINE = {"ref", "span", "b", "i", "u", "ins", "del", "quotedText", "date", "term", "abbr", "sub", "sup"}
_IGNORED = {"meta", "preface", "num", "heading"}


_NUM_TAG = f"{{{AKN_NS}}}num"
_HEADING_TAG = f"{{{AKN_NS}}}heading"


def _render_inline(
    el: ET.Element, ctx: RefContext, stats: RenderStats, *, normalize_ordinals: bool = True,
) -> str:
    tag = _LOCAL_CACHE.get(el.tag)
    if tag is None:
        tag = _local(el.tag)
    if tag == "br" or tag == "eol":
        return "\n"
    if tag == "ref":
        href = el.get("href") or ""
        label = _text(el) or href
        rendered, kind = resolve_ref(
            href, label, ctx, with_kind=True, normalize_ordinals=normalize_ordinals,
        )
        if kind == "internal":
            stats.internal_links += 1
        elif kind == "external":
            stats.external_links += 1
        else:
            stats.unresolved_links += 1
        return rendered
    if not len(el):
        value = el.text or ""
    else:
        parts = [el.text or ""]
        for child in el:
            parts.append(_render_inline(child, ctx, stats, normalize_ordinals=normalize_ordinals))
            if child.tail:
                parts.append(child.tail)
        value = "".join(parts)
    if tag == "sup" or tag == "sub":
        return f"<{tag}>{value}</{tag}>"
    return value


def _render_table(
    el: ET.Element,
    lines: list[str],
    ctx: RefContext,
    stats: RenderStats,
    *,
    normalize_ordinals: bool = True,
) -> None:
    rows = []
    for row in el.iter():
        if _local(row.tag) == "tr":
            rows.append([
                _render_inline(c, ctx, stats, normalize_ordinals=normalize_ordinals)
                for c in row
                if _local(c.tag) in {"th", "td"}
            ])
    if not rows:
        return
    width = max(map(len, rows))
    rows = [[cell.strip().replace("|", "\\|").replace("\n", "<br>") for cell in r]
            + [""] * (width - len(r)) for r in rows]
    lines.extend(["| " + " | ".join(rows[0]) + " |", "| " + " | ".join(["---"] * width) + " |"])
    lines.extend("| " + " | ".join(row) + " |" for row in rows[1:])
    lines.append("")


def _render_block(el: ET.Element, lines: list[str], ctx: RefContext, stats: RenderStats,
                  level: int = 2, ancestors: tuple[str, ...] = (),
                  intervals: dict[str, tuple[str | None, str | None]] | None = None,
                  *, used_anchors: set[str] | None = None,
                  emitted_anchors: set[str] | None = None) -> None:
    tag = _LOCAL_CACHE.get(el.tag)
    if tag is None:
        tag = _local(el.tag)
    if tag in _IGNORED:
        return
    if tag == "p":
        text = _render_inline(el, ctx, stats, normalize_ordinals=used_anchors is not None).strip()
        if text:
            if used_anchors is not None:
                if "\xa0" in text:
                    text = text.replace("\xa0", " ")
                if "\n" in text:
                    text = "\n".join(line.strip() for line in text.splitlines()).strip()
            if text:
                lines.extend([text, ""])
        return
    if tag in _HEADINGS:
        if tag == "article" and used_anchors is not None and _editorial_note(el):
            tag = "note"
        anchor = _anchor(el, ancestors, normalize_ordinals=used_anchors is not None)
        if tag == "article" and emitted_anchors is not None:
            if anchor in emitted_anchors:
                base = anchor
                occurrence = 1
                while anchor in emitted_anchors or (
                    used_anchors is not None and anchor in used_anchors
                ):
                    occurrence += 1
                    anchor = f"{base}-{occurrence}"
            emitted_anchors.add(anchor)
            if used_anchors is not None:
                used_anchors.add(anchor)
        valid_from, valid_to = _validity(el, intervals or {})
        num = _text(el.find(_NUM_TAG))
        heading = _text(el.find(_HEADING_TAG))
        title = " — ".join(x for x in (num, heading) if x)
        if title:
            lines.extend([_anchor_tag(anchor, valid_from, valid_to, tag), f"{'#' * min(level, 6)} {title}", ""])
        if tag == "article":
            stats.articles += 1
            stats.article_intervals.append(
                {"anchor": anchor, "valid_from": valid_from, "valid_to": valid_to}
            )
        next_level = level + 1
        next_ancestors = (*ancestors, anchor)
        for child in el:
            ctag = _LOCAL_CACHE.get(child.tag) or _local(child.tag)
            if ctag != "num" and ctag != "heading":
                _render_block(
                    child, lines, ctx, stats, next_level, next_ancestors, intervals,
                    used_anchors=used_anchors, emitted_anchors=emitted_anchors,
                )
        return
    if tag == "table":
        _render_table(el, lines, ctx, stats, normalize_ordinals=used_anchors is not None)
        return
    if tag in _NUMBERED_CONTAINERS and used_anchors is not None:
        num = _text(el.find(_NUM_TAG))
        sub_id = _sub_anchor(el.get("eId") or el.get("id") or "")
        if sub_id and (
            sub_id in used_anchors
            or (emitted_anchors is not None and sub_id in emitted_anchors)
        ):
            sub_id = None
        start_idx = len(lines)
        for child in el:
            ctag = _LOCAL_CACHE.get(child.tag) or _local(child.tag)
            if ctag != "num":
                _render_block(
                    child, lines, ctx, stats, level, ancestors, intervals,
                    used_anchors=used_anchors, emitted_anchors=emitted_anchors,
                )
        first_text_idx = next(
            (
                idx for idx in range(start_idx, len(lines))
                if lines[idx] and not lines[idx].startswith("<a ")
            ),
            None,
        )
        safe_num = num if num and not any(ch in num for ch in ('"', "<", ">", "\n")) else None
        if safe_num and first_text_idx is not None:
            child_numbered = (
                first_text_idx > start_idx and "data-akn-num=" in lines[first_text_idx - 1]
            )
            if child_numbered:
                attrs: list[str] = []
                if sub_id:
                    attrs.append(f'id="{sub_id}"')
                    used_anchors.add(sub_id)
                    if emitted_anchors is not None:
                        emitted_anchors.add(sub_id)
                attrs.append(f'data-akn-num="{safe_num}"')
                lines[start_idx:start_idx] = [f"<a {' '.join(attrs)}></a>", safe_num, ""]
                return
            if not lines[first_text_idx].startswith(f"{safe_num} "):
                lines[first_text_idx] = f"{safe_num} {lines[first_text_idx]}"
                attrs = []
                if sub_id:
                    attrs.append(f'id="{sub_id}"')
                    used_anchors.add(sub_id)
                    if emitted_anchors is not None:
                        emitted_anchors.add(sub_id)
                attrs.append(f'data-akn-num="{safe_num}"')
                lines.insert(first_text_idx, f"<a {' '.join(attrs)}></a>")
                return
        if sub_id and first_text_idx is not None:
            used_anchors.add(sub_id)
            if emitted_anchors is not None:
                emitted_anchors.add(sub_id)
            lines.insert(first_text_idx, f'<a id="{sub_id}"></a>')
        return
    if tag == "doc":
        if attached := attached_article(el, historical=used_anchors is None):
            anchor, title, derived = attached
            if used_anchors is not None:
                anchor = normalize_fragment(anchor)
            if derived and used_anchors is not None:
                base = anchor
                occurrence = 1
                while anchor in used_anchors:
                    occurrence += 1
                    anchor = f"{base}-{occurrence}"
                used_anchors.add(anchor)
            elif emitted_anchors is not None:
                if anchor in emitted_anchors:
                    base = anchor
                    occurrence = 1
                    while anchor in emitted_anchors or (
                        used_anchors is not None and anchor in used_anchors
                    ):
                        occurrence += 1
                        anchor = f"{base}-{occurrence}"
                emitted_anchors.add(anchor)
                if used_anchors is not None:
                    used_anchors.add(anchor)
            lines.extend([
                _anchor_tag(anchor, None, None, "article", derived=derived),
                f"{'#' * min(level, 6)} {title}", "",
            ])
            stats.articles += 1
            stats.article_intervals.append(
                {"anchor": anchor, "valid_from": None, "valid_to": None}
            )
    if tag in _INLINE:
        text = _render_inline(el, ctx, stats, normalize_ordinals=used_anchors is not None)
        if text:
            lines.extend([text, ""])
        return
    if tag not in _CONTAINERS:
        stats.unsupported_tags.add(tag)
    if len(el):
        for child in el:
            _render_block(
                child, lines, ctx, stats, level, ancestors, intervals,
                used_anchors=used_anchors, emitted_anchors=emitted_anchors,
            )
    else:
        text = (el.text or "").strip()
        if text:
            lines.extend([text, ""])


def body_to_markdown(
    root: ET.Element, ctx: RefContext, *, historical: bool = False,
) -> tuple[str, RenderStats]:
    """Keep the original heading layout for immutable history blobs and their digests."""
    lines: list[str] = []
    stats = RenderStats()
    document = next((child for child in root if _local(child.tag) in {"act", "doc"}), root)
    intervals = _temporal_intervals(root, document)
    used_anchors: set[str] | None = None
    emitted_anchors: set[str] | None = None
    if not historical:
        # Keep published fragment IDs even if a new attachment precedes them.
        used_anchors = {
            normalize_fragment(match[0]) for doc in document.iter(f"{{{AKN_NS}}}doc")
            if (match := attached_article(doc, historical=True))
        }
        used_anchors.update(
            normalize_fragment(eid.replace("__", "-"))
            for article in document.iter(f"{{{AKN_NS}}}article")
            if (eid := article.get("eId") or article.get("id"))
        )
        emitted_anchors = set()
    for child in document:
        if _local(child.tag) not in {"meta", "preface"}:
            _render_block(
                child, lines, ctx, stats, intervals=intervals,
                used_anchors=used_anchors, emitted_anchors=emitted_anchors,
            )
    while lines and not lines[-1].strip():
        lines.pop()
    return "\n".join(lines), stats


def parse_akn_xml(content: str) -> ET.Element:
    if not content.strip():
        raise ValueError("Empty content")
    return ET.fromstring(content)


def akn_xml_to_markdown(content: str, urn_index: dict[str, str], source_repo_path: str,
                        source_format: str = "V") -> tuple[AknFrontmatter, str, RenderStats]:
    root = parse_akn_xml(content)
    fm = extract_frontmatter(root, source_format)
    body, stats = body_to_markdown(root, RefContext(urn_index, source_repo_path))
    return fm, format_frontmatter(fm) + body + "\n", stats
