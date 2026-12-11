"""Incremental acquisition of original Gazzetta publications, kept apart from consolidations."""

from __future__ import annotations

import hashlib
import json
import re
import time
from io import BytesIO
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import parse_qs, urldefrag, urljoin, urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .dataset import load_json, write_json
from .supplemental import _akn_document

BASE = "https://www.gazzettaufficiale.it"
SERIES = {"sg": "serie_generale", "s1": "corte_costituzionale",
          "s2": "unione_europea", "s3": "regioni", "s4": "concorsi",
          "s5": "contratti", "p2": "parte_seconda"}


class Page(HTMLParser):
    def __init__(self, text: str):
        super().__init__(convert_charrefs=True)
        self.links: list[tuple[str, str]] = []
        self.frames: list[str] = []
        self.metadata: dict[str, str] = {}
        self._link: str | None = None
        self._label: list[str] = []
        self._title = False
        self.title: list[str] = []
        self.headings: dict[str, list[str]] = {"h2": [], "h3": []}
        self._heading: str | None = None
        self.feed(text)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "a" and attrs.get("href"):
            self._link, self._label = attrs["href"], []
        if tag == "iframe" and attrs.get("src"):
            self.frames.append(attrs["src"])
        if tag == "meta" and attrs.get("property"):
            self.metadata[attrs["property"]] = attrs.get("content") or attrs.get("resource", "")
        if attrs.get("property") == "eli:title":
            self._title = True
        if tag in self.headings and "consultazione" in attrs.get("class", ""):
            self._heading = tag

    def handle_data(self, data):
        if self._link:
            self._label.append(data)
        if self._title:
            self.title.append(data)
        if self._heading:
            self.headings[self._heading].append(data)

    def handle_endtag(self, tag):
        if tag == "a" and self._link:
            self.links.append((self._link, " ".join("".join(self._label).split())))
            self._link = None
        if tag == "span":
            self._title = False
        if tag == self._heading:
            self._heading = None


class Body(HTMLParser):
    def __init__(self, text: str):
        super().__init__(convert_charrefs=True)
        self.depth = 0
        self.parts: list[str] = []
        self.feed(text)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag in {"pre", "div"} and (tag == "pre" or "bodyTesto" in attrs.get("class", "")):
            self.depth += 1
        elif self.depth and tag == "div":
            self.depth += 1
        if self.depth and tag in {"br", "p", "tr", "li"}:
            self.parts.append("\n")
        elif self.depth and tag in {"td", "th"}:
            self.parts.append(" | ")

    def handle_endtag(self, tag):
        if self.depth and tag in {"pre", "div"}:
            self.depth -= 1

    def handle_data(self, data):
        if self.depth:
            self.parts.append(data)

    def text(self):
        return "\n".join(line.rstrip() for line in "".join(self.parts).splitlines()).strip()


def official_url(url: str) -> str:
    url = urldefrag(urljoin(BASE, url))[0]
    parts = urlparse(url)
    if parts.scheme != "https" or parts.netloc != "www.gazzettaufficiale.it":
        raise ValueError(f"non-official Gazzetta URL: {url}")
    return url


def reject_error_page(data: bytes, url: str, *, status_code: int = 200) -> None:
    if b"Request Rejected" in data[:4096] or b"<title>Access Denied" in data[:4096]:
        raise ValueError(f"Gazzetta rejected the request (HTTP {status_code} error page): {url}")


class Collector:
    def __init__(self, destination: Path):
        self.destination = destination
        self.cache = destination / "http"
        self.cache.mkdir(parents=True, exist_ok=True)
        self.session = requests.Session()
        self.session.headers["User-Agent"] = "ItaliaCorpus/2 (public legal research; cached requests)"
        self.session.mount("https://", HTTPAdapter(max_retries=Retry(
            total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504],
        )))

    def get(self, url: str, *, refresh: bool = False) -> bytes:
        return self.request(url, refresh=refresh)

    def request(self, url: str, *, data: dict | None = None, refresh: bool = False) -> bytes:
        url = official_url(url)
        key = url if data is None else url + json.dumps(data, sort_keys=True)
        path = self.cache / hashlib.sha256(key.encode()).hexdigest()
        if path.is_file() and not refresh:
            cached = path.read_bytes()
            reject_error_page(cached, url)
            return cached
        for _ in range(5):
            response = (self.session.get(url, timeout=(10, 45), allow_redirects=False) if data is None else
                        self.session.post(url, data=data, timeout=(10, 45), allow_redirects=False))
            if response.is_redirect:
                url = official_url(urljoin(url, response.headers["Location"]))
                if response.status_code in {301, 302, 303}:
                    data = None
                continue
            response.raise_for_status()
            reject_error_page(response.content, url)
            temporary = path.with_suffix(".tmp")
            temporary.write_bytes(response.content)
            temporary.replace(path)
            time.sleep(0.15)
            return response.content
        raise ValueError("too many Gazzetta redirects")
    def acquire_act(self, url: str, series: str) -> dict:
        url = official_url(url)
        raw = self.get(url)
        page = Page(raw.decode("utf-8"))
        metadata = page.metadata
        code = metadata.get("eli:id_local")
        publication = metadata.get("eli:date_publication")
        identity_source = "ELI"
        if not code or not publication:
            params = parse_qs(urlparse(url).query)
            code = params.get("atto.codiceRedazionale", [""])[0]
            publication = params.get("atto.dataPubblicazioneGazzetta", [""])[0]
            frames_agree = any(
                parse_qs(urlparse(frame).query).get("atto.codiceRedazionale") == [code]
                and parse_qs(urlparse(frame).query).get("atto.dataPubblicazioneGazzetta") == [publication]
                for frame in page.frames
            )
            if not (urlparse(url).path.startswith(f"/atto/{SERIES[series]}/caricaDettaglioAtto/")
                    and frames_agree and page.headings["h3"]):
                raise ValueError(f"missing verifiable Gazzetta identity: {url}")
            identity_source = "official URL and article frames"
        if not code or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]*", code) or not publication:
            raise ValueError(f"missing Gazzetta ELI identity: {url}")
        date.fromisoformat(publication)
        body_urls: list[tuple[str, str]] = []
        tree_urls = [u for u in page.frames if "caricaAlberoArticoli" in u]
        for tree_url in tree_urls:
            tree = Page(self.get(tree_url).decode("utf-8"))
            body_urls.extend((u, label) for u, label in tree.links if "caricaArticolo?" in u)
        if not body_urls:
            body_urls = [(u, "testo") for u in page.frames if "caricaArticoloDefault" in u]
        if not body_urls:
            raise ValueError(f"no article tree or body: {url}")
        articles = []
        empty_sections = []
        text_complete = True
        resources = [{"url": url, "sha256": hashlib.sha256(raw).hexdigest()}]
        for index, (body_url, label) in enumerate(dict.fromkeys(body_urls), 1):
            data = self.get(body_url)
            text = Body(data.decode("utf-8")).text()
            resources.append({"url": official_url(body_url), "sha256": hashlib.sha256(data).hexdigest()})
            pdf_links = {official_url(u) for u, _ in Page(data.decode("utf-8")).links
                         if "caricaPdf?" in u or urlparse(u).path.lower().endswith(".pdf")}
            for pdf_url in sorted(pdf_links):
                from pypdf import PdfReader
                from pypdf.errors import PdfReadError

                pdf = self.get(pdf_url)
                if not pdf.startswith(b"%PDF-"):
                    raise ValueError(f"Gazzetta attachment is not PDF: {pdf_url}")
                digest = hashlib.sha256(pdf).hexdigest()
                asset = self.destination / "assets" / f"{digest}.pdf"
                asset.parent.mkdir(parents=True, exist_ok=True)
                asset.write_bytes(pdf)
                extraction_error = None
                try:
                    extracted = "\n".join(page.extract_text(extraction_mode="layout") or ""
                                          for page in PdfReader(BytesIO(pdf)).pages).strip()
                    status = "extracted" if extracted else "requires_ocr"
                except PdfReadError as exc:
                    # Keep the original even when the upstream PDF cannot be parsed.
                    extracted, status, extraction_error = "", "unreadable_pdf", str(exc)
                if not extracted:
                    text_complete = False
                resources.append({"url": pdf_url, "sha256": digest, "format": "pdf",
                                  "path": str(asset.relative_to(self.destination)),
                                  "text_status": status} |
                                 ({"extraction_error": extraction_error} if extraction_error else {}))
                if extracted:
                    text += "\n\n" + extracted
            if text:
                articles.append((label or str(index), text))
            else:
                empty_sections.append({"label": label, "url": official_url(body_url)})
                if label.casefold() != "allegati":
                    text_complete = False
        if not articles and not any(r.get("format") == "pdf" for r in resources):
            raise ValueError(f"Gazzetta act has no text or source attachment: {url}")
        identifier = f"urn:gu:{series}:{publication};{code}"
        kind = metadata.get("eli:type_document", "").split("#")[-1].replace("_", " ")
        if not kind:
            kind = next((parse_qs(urlparse(frame).query).get("atto.tipoProvvedimento", [""])[0]
                         for frame in page.frames if "caricaArticoloDefault" in frame), "ATTO")
        cached_detail = self.cache / hashlib.sha256(url.encode()).hexdigest()
        acquired = datetime.fromtimestamp(cached_detail.stat().st_mtime, timezone.utc).isoformat() \
            if cached_detail.is_file() else datetime.now(timezone.utc).isoformat()
        source = {
            "code": code, "date": metadata.get("eli:date_document", ""),
            "publication_date": publication, "number": metadata.get("eli:number", ""),
            "type": kind, "title": " ".join("".join(page.title or page.headings["h3"]).split()),
            "urn": identifier, "publisher": "Gazzetta Ufficiale", "url": url,
            "acquired_at": acquired,
        }
        root = _akn_document(source, articles)
        target = self.destination / "xml" / series / f"{publication}-{code}.xml"
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_suffix(".tmp")
        ET.ElementTree(root).write(temporary, encoding="utf-8", xml_declaration=True)
        temporary.replace(target)
        return source | {"path": str(target.relative_to(self.destination)),
                         "resources": resources, "articles": len(articles), "series": series,
                         "text_complete": text_complete, "empty_sections": empty_sections,
                         "identity_source": identity_source,
                         "xml_sha256": hashlib.sha256(target.read_bytes()).hexdigest()}


def collect(destination: Path, since: str | None = None, until: str | None = None,
            series: tuple[str, ...] = ("sg",)) -> dict:
    end = date.fromisoformat(until) if until else date.today()
    start = date.fromisoformat(since) if since else end - timedelta(days=29)
    if start > end or not series or any(value not in SERIES for value in series):
        raise ValueError("invalid Gazzetta date interval or series")
    if start < date.today() - timedelta(days=29):
        raise ValueError("30-day discovery cannot backfill older dates; supply archived issue URLs with gazzetta-act")
    collector = Collector(destination)
    inventory = load_json(destination / "inventory.json", {"schema_version": 1, "acts": {}})
    completed = []
    for value in series:
        index = Page(collector.get(f"/30giorni/{SERIES[value]}", refresh=True).decode("utf-8"))
        issues = set()
        recognized = 0
        for url, _ in index.links:
            if "/gazzetta/" not in url or "caricaDettaglio?" not in url:
                continue
            recognized += 1
            published = parse_qs(urlparse(url).query).get("dataPubblicazioneGazzetta", [""])[0]
            if start.isoformat() <= published <= end.isoformat():
                issues.add(official_url(url))
        if not recognized:
            raise ValueError(f"unrecognized Gazzetta index for {value}; checkpoint unchanged")
        for issue in sorted(issues):
            page = Page(collector.get(issue).decode("utf-8"))
            acts = sorted({official_url(u) for u, _ in page.links if "caricaDettaglioAtto/" in u})
            if not acts:
                raise ValueError(f"empty Gazzetta issue: {issue}")
            for url in acts:
                previous = inventory["acts"].get(url)
                cached = destination / previous["path"] if previous else None
                if (cached and cached.is_file()
                        and hashlib.sha256(cached.read_bytes()).hexdigest() == previous["xml_sha256"]):
                    continue
                inventory["acts"][url] = collector.acquire_act(url, value)
                write_json(destination / "inventory.json", inventory)
            completed.append(issue)
    inventory["coverage"] = {"since": start.isoformat(), "until": end.isoformat(),
                             "series": list(series), "issues": completed,
                             "checked_at": datetime.now(timezone.utc).isoformat()}
    write_json(destination / "inventory.json", inventory)
    return inventory


def reconcile(inventory: dict, candidates) -> tuple[dict[str, str], list[dict]]:
    """Only exact code+publication-date matches may share a canonical act identity."""
    identities: dict[tuple[str, str], set[str]] = {}
    for candidate in candidates:
        fm = candidate.metadata
        if (fm.data_pubblicazione and fm.urn and fm.urn.startswith("urn:nir:")
                and getattr(fm, "fonte", "Normattiva") == "Normattiva"):
            identities.setdefault((fm.codice_redazionale, fm.data_pubblicazione), set()).add(fm.urn)
    aliases, unresolved = {}, []
    for source in inventory.get("acts", {}).values():
        matches = identities.get((source["code"], source["publication_date"]), set())
        if len(matches) == 1:
            aliases[source["urn"]] = next(iter(matches))
        else:
            unresolved.append({"urn": source["urn"], "reason": "ambiguous" if matches else "unmatched"})
    return aliases, unresolved


def add_to_snapshot(snapshot: Path, destination: Path, inventory: dict, candidates) -> dict:
    from .akn import akn_xml_to_markdown

    aliases, unresolved = reconcile(inventory, candidates)
    index = {candidate.metadata.urn: candidate.repo_path for candidate in candidates}
    files = []
    for source in inventory.get("acts", {}).values():
        xml = destination / source["path"]
        if hashlib.sha256(xml.read_bytes()).hexdigest() != source["xml_sha256"]:
            raise ValueError(f"Gazzetta XML checksum mismatch: {xml}")
        path = f"originals/{source['series']}/{source['publication_date']}-{source['code']}.md"
        _, markdown, _ = akn_xml_to_markdown(xml.read_text(encoding="utf-8"), index, path, "O")
        target = snapshot / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(markdown, encoding="utf-8")
        files.append(path)
        for resource in source.get("resources", []):
            if resource.get("format") != "pdf":
                continue
            original = destination / resource["path"]
            if hashlib.sha256(original.read_bytes()).hexdigest() != resource["sha256"]:
                raise ValueError(f"Gazzetta attachment checksum mismatch: {original}")
            import shutil
            asset = snapshot / "originals" / "assets" / original.name
            asset.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(original, asset)
    write_json(snapshot / "source-aliases.json", aliases)
    write_json(snapshot / "gazzetta-provenance.json", inventory)
    return {"originals": len(files), "matched": len(aliases), "unresolved": unresolved,
            "coverage": inventory.get("coverage"), "files": files}
