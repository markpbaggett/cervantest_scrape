# /// script
# requires-python = ">=3.10"
# dependencies = ["requests", "beautifulsoup4"]
# ///
"""
Harvest the legacy "Iconography of Don Quixote" site
(cervantes.library.tamu.edu/dqiDisplayInterface) into source-faithful data.

No crosswalking: field names are the labels the site itself displays, values
are as displayed (text, plus the original cell HTML where the site uses markup),
and identifiers are the site's own (edition id, image filename).

Stages (resumable; every fetched page is cached under data/cache/):
  1. Complete Edition List  -> one record per edition row
  2. Edition image gallery  -> ordered list of image filenames per edition
  3. Image detail page      -> the per-image label/value table, when present

Outputs:
  data/editions/<edition>.json  one file per edition, images nested in order
  data/editions.jsonl           all editions in listing order
  data/editions.csv             one row per edition, columns = listing headers
  data/images.csv               one row per image, columns = detail-page labels

Usage:
  uv run harvest.py                       # everything
  uv run harvest.py --limit-listing 1     # first listing page only (test)
  uv run harvest.py --export-only         # rebuild jsonl/csv from JSON files
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.parse import parse_qs, quote, urljoin, urlparse

import requests
from bs4 import BeautifulSoup

SITE = "https://cervantes.library.tamu.edu/"
BASE = SITE + "dqiDisplayInterface/"
IMG_ROOT = SITE + "/cervantes/DQIIMAGES/"  # the site itself uses the double slash
LIST_URL = (
    BASE + "doSearchEditions.jsp?ftMode=phrase&ftFields=publisher&freeText="
    "&year1=1500&year2=2100&places=All&languages=All&volumes=all&sizes=all"
    "&libraries=all&page={page}&orderBy=1"
)
GALLERY_URL = BASE + "doSearchImages.jsp?id={id}&orderBy=1&page={page}"
DETAIL_URL = BASE + "displayMidImage.jsp?edition={id}&image={image}"

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
CACHE = DATA / "cache"
ED_DIR = DATA / "editions"

# Column headers exactly as shown on the Complete Edition List
LISTING_HEADERS = ["Year", "Place", "Publisher", "Title", "Author", "Translator",
                   "Editor", "Lang.", "Vol.", "Size", "Index", "References", "Library"]
# Rows under each edition, labelled in bold on the site
EXTRA_ROW_LABELS = ["Illustrations", "Description"]
# Labels on displayMidImage.jsp, in display order (unknown labels are kept too)
DETAIL_LABELS = ["Image", "Illustration No.", "Illustrator", "Engraver", "Lithographer",
                 "Title Caption", "Title Supplied", "Part", "Chapter", "Subject",
                 "Illustration Type", "Technique", "Color", "Volume", "Page Number",
                 "Image Dimension", "Page Dimension", "Commentary", "Notes"]

_tls = threading.local()
_rate_lock = threading.Lock()
_last_req = [0.0]


def session() -> requests.Session:
    if not hasattr(_tls, "s"):
        _tls.s = requests.Session()
        _tls.s.headers["User-Agent"] = "dqi-archive-harvester/1.0 (library migration)"
    return _tls.s


def fetch(url: str, cache_name: str, delay: float) -> str:
    """GET with on-disk cache, a global politeness delay, and retries."""
    path = CACHE / cache_name
    if path.exists():
        return path.read_text(encoding="utf-8")
    err = ""
    for attempt in range(5):
        with _rate_lock:
            wait = _last_req[0] + delay - time.time()
            if wait > 0:
                time.sleep(wait)
            _last_req[0] = time.time()
        try:
            r = session().get(url, timeout=60)
            if r.status_code == 200:
                r.encoding = "utf-8"
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(r.text, encoding="utf-8")
                return r.text
            err = f"HTTP {r.status_code}"
        except requests.RequestException as e:
            err = str(e)
        time.sleep(2 ** attempt)
    raise RuntimeError(f"failed {url}: {err}")


def clean(text: str | None) -> str:
    if text is None:
        return ""
    text = text.replace("\xa0", " ").replace("&nbsp;", " ").replace("&nbsp", " ")
    return re.sub(r"[ \t\r\f\v]+", " ", re.sub(r"\s*\n\s*", "\n", text)).strip()


def text_of(el) -> str:
    """Displayed text. <br> becomes a newline; inline tags add no spaces."""
    if el is None:
        return ""
    el = BeautifulSoup(str(el), "html.parser")
    for br in el.find_all("br"):
        br.replace_with("\n")
    t = el.get_text("")
    lines = [re.sub(r"\s+", " ", ln.replace("\xa0", " ")).strip() for ln in t.split("\n")]
    return "\n".join(ln for ln in lines if ln)


def inner_html(el) -> str:
    return clean(el.decode_contents()) if el is not None else ""


# ------------------------------------------------------------ 1. edition list
def parse_listing(html: str) -> tuple[list[dict], int]:
    soup = BeautifulSoup(html, "html.parser")
    m = re.search(r"Page\s*<font[^>]*>\s*\d+/(\d+)", html)
    last_page = int(m.group(1)) if m else 1
    editions = []
    for tr in soup.find_all("tr", attrs={"height": "30"}):
        tds = tr.find_all("td", recursive=False)
        if not tds or tds[0].get("rowspan") != "3":
            continue
        browse_td, cells = tds[0], tds[1:]
        fields: dict[str, str] = {}
        html_fields: dict[str, str] = {}
        links: dict[str, str] = {}
        for label, td in zip(LISTING_HEADERS, cells):
            fields[label] = text_of(td)
            if td.find(["i", "b", "a", "br"]):
                html_fields[label] = inner_html(td)
            a = td.find("a", href=True)
            if a:
                links[label] = urljoin(BASE, a["href"])
        a = browse_td.find("a", href=True)
        edition_id = ""
        if a:
            links["Browse Images"] = urljoin(BASE, a["href"])
            edition_id = parse_qs(urlparse(a["href"]).query).get("id", [""])[0]
            img = a.find("img")
            if img is not None:
                links["Browse Images thumbnail"] = urljoin(BASE, img["src"])
        sib = tr
        for _ in range(2):
            sib = sib.find_next_sibling("tr")
            td = sib.find("td") if sib else None
            b = td.find("b") if td else None
            if not b:
                continue
            label = clean(b.get_text()).rstrip(":")
            b.extract()
            fields[label] = text_of(td)
            if td.find(["i", "b", "a", "br"]):
                html_fields[label] = inner_html(td)
        editions.append({"edition_id": edition_id, "fields": fields,
                         "fields_html": html_fields, "links": links})
    return editions, last_page


def edition_key(ed: dict) -> str:
    if ed["edition_id"]:
        return ed["edition_id"]
    # Editions without images have no id on the site; derive a stable one.
    f = ed["fields"]
    basis = "|".join(f.get(k, "") for k in ("Year", "Place", "Publisher", "Title"))
    return "noimages-" + hashlib.sha1(basis.encode()).hexdigest()[:10]


def harvest_listing(args) -> list[dict]:
    out: list[dict] = []
    page, last = 1, 1
    while page <= last:
        url = LIST_URL.format(page=page)
        eds, last = parse_listing(fetch(url, f"listing/page-{page:03d}.html", args.delay))
        for e in eds:
            out.append({"source": {"listing_url": url, "listing_page": page,
                                   "listing_position": len(out) + 1}, **e})
        print(f"listing page {page}/{last}: {len(eds)} editions", file=sys.stderr)
        if args.limit_listing and page >= args.limit_listing:
            break
        page += 1
    seen: dict[str, int] = {}
    for e in out:
        k = edition_key(e)
        seen[k] = seen.get(k, 0) + 1
        e["edition_key"] = k if seen[k] == 1 else f"{k}-{seen[k]}"  # listed twice
    return out


# ------------------------------------------------------------ 2. gallery
def parse_gallery(html: str) -> tuple[list[str], int, int]:
    m = re.search(r"Page\s*<font[^>]*>\s*\d+/(\d+)</font>,\s*<font[^>]*>\s*(\d+)", html)
    last, total = (int(m.group(1)), int(m.group(2))) if m else (1, 0)
    names = re.findall(r'displayMidImage\.jsp\?edition=\d+&image=([^"]+)"', html, re.I)
    return names, last, total


# ------------------------------------------------------------ 3. image detail
def parse_detail(html: str) -> tuple[dict, dict]:
    soup = BeautifulSoup(html, "html.parser")
    fields, html_fields = {}, {}
    for hdr in soup.select("td.header"):
        data = hdr.find_next_sibling("td")
        if data is None:
            continue
        label = clean(hdr.get_text())
        fields[label] = text_of(data)
        if data.find(["i", "b", "a", "br"]):
            html_fields[label] = inner_html(data)
    return fields, html_fields


def process_edition(ed: dict, args) -> dict:
    out_path = ED_DIR / f"{ed['edition_key']}.json"
    if out_path.exists() and not args.refresh:
        return json.loads(out_path.read_text(encoding="utf-8"))
    ed = dict(ed)
    ed["images"] = []
    eid = ed["edition_id"]
    if eid:
        names: list[str] = []
        page, last, total = 1, 1, 0
        while page <= last:
            n, last, total = parse_gallery(
                fetch(GALLERY_URL.format(id=eid, page=page), f"gallery/{eid}/page-{page:03d}.html", args.delay))
            names.extend(n)
            page += 1
        ed["source"]["gallery_url"] = GALLERY_URL.format(id=eid, page=1)
        ed["source"]["gallery_image_count"] = total
        if total and total != len(names):
            print(f"WARN {eid}: site reports {total} images, found {len(names)}", file=sys.stderr)
        for seq, fname in enumerate(names, 1):
            enc = quote(fname)
            img = {
                "sequence": seq,  # position in the site's gallery
                "filename": fname,
                "urls": {
                    "largeimages": f"{IMG_ROOT}largeimages/{eid}/{enc}",
                    "images": f"{IMG_ROOT}images/{eid}/{enc}",
                    "thumbnails": f"{IMG_ROOT}thumbnails/{eid}/{enc}",
                    "detail_page": DETAIL_URL.format(id=eid, image=enc),
                },
            }
            if not args.skip_details:
                html = fetch(img["urls"]["detail_page"], f"detail/{eid}/{quote(fname, safe='')}.html", args.delay)
                img["fields"], img["fields_html"] = parse_detail(html)
                img["has_detail_table"] = bool(img["fields"])
            ed["images"].append(img)
    tmp = out_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(ed, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(out_path)
    return ed


# ------------------------------------------------------------ export
def export() -> None:
    eds = [json.loads(p.read_text(encoding="utf-8")) for p in ED_DIR.glob("*.json")]
    eds.sort(key=lambda e: e["source"]["listing_position"])
    with open(DATA / "editions.jsonl", "w", encoding="utf-8") as f:
        for e in eds:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")

    ed_cols = (["edition_key", "edition_id"] + LISTING_HEADERS + EXTRA_ROW_LABELS
               + [f"{h} (html)" for h in ["Title"] + EXTRA_ROW_LABELS]
               + ["Browse Images", "Browse Images thumbnail", "Title link",
                  "image_count", "listing_page", "listing_position"])
    with open(DATA / "editions.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=ed_cols, extrasaction="ignore")
        w.writeheader()
        for e in eds:
            row = {"edition_key": e["edition_key"], "edition_id": e["edition_id"], **e["fields"],
                   **{f"{k} (html)": v for k, v in e["fields_html"].items()},
                   "Browse Images": e["links"].get("Browse Images", ""),
                   "Browse Images thumbnail": e["links"].get("Browse Images thumbnail", ""),
                   "Title link": e["links"].get("Title", ""),
                   "image_count": len(e.get("images", [])),
                   "listing_page": e["source"]["listing_page"],
                   "listing_position": e["source"]["listing_position"]}
            w.writerow(row)

    extra = sorted({k for e in eds for i in e.get("images", []) for k in i.get("fields", {})} - set(DETAIL_LABELS))
    labels = DETAIL_LABELS + extra
    img_cols = (["edition_key", "edition_id", "sequence", "filename", "has_detail_table"] + labels
                + [f"{l} (html)" for l in labels] + ["largeimages", "images", "thumbnails", "detail_page"])
    with open(DATA / "images.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=img_cols, extrasaction="ignore")
        w.writeheader()
        for e in eds:
            for i in e.get("images", []):
                w.writerow({"edition_key": e["edition_key"], "edition_id": e["edition_id"],
                            "sequence": i["sequence"], "filename": i["filename"],
                            "has_detail_table": i.get("has_detail_table", ""),
                            **i.get("fields", {}),
                            **{f"{k} (html)": v for k, v in i.get("fields_html", {}).items()},
                            **i["urls"]})
    n_img = sum(len(e.get("images", [])) for e in eds)
    print(f"exported {len(eds)} editions, {n_img} images", file=sys.stderr)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit-listing", type=int, default=0, help="stop after N listing pages")
    ap.add_argument("--only", nargs="*", help="only these edition ids/keys")
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--delay", type=float, default=0.25, help="min seconds between requests (global)")
    ap.add_argument("--skip-details", action="store_true")
    ap.add_argument("--refresh", action="store_true", help="re-parse cached HTML into edition JSON")
    ap.add_argument("--export-only", action="store_true")
    args = ap.parse_args()
    ED_DIR.mkdir(parents=True, exist_ok=True)
    if args.export_only:
        return export()

    editions = harvest_listing(args)
    (DATA / "listing.json").write_text(json.dumps(editions, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"{len(editions)} editions ({sum(1 for e in editions if e['edition_id'])} with images)", file=sys.stderr)
    if args.only:
        editions = [e for e in editions if e["edition_key"] in args.only]

    done = 0
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futs = {pool.submit(process_edition, e, args): e for e in editions}
        for f in as_completed(futs):
            e = futs[f]
            try:
                r = f.result()
                done += 1
                print(f"[{done}/{len(editions)}] {e['edition_key']} images={len(r['images'])}", file=sys.stderr)
            except Exception as ex:  # keep going; rerun to retry
                print(f"ERROR {e['edition_key']}: {ex}", file=sys.stderr)
    export()


if __name__ == "__main__":
    main()
