# /// script
# requires-python = ">=3.10"
# dependencies = ["requests"]
# ///
"""
Download page images listed in data/editions/*.json, mirroring the source
layout exactly:

    <out>/<size>/<edition id>/<original filename>
    e.g. images/largeimages/1067/1533-(1978)-Madrid-Biblioteca-01-001-c.jpg

which corresponds 1:1 to
    https://cervantes.library.tamu.edu//cervantes/DQIIMAGES/<size>/<id>/<filename>

Every file is logged in data/images_manifest.csv (bytes, sha256, source URL),
which ties it back to its edition and gallery sequence. Resumable.

Usage:
  uv run download_images.py                          # largeimages -> ./images
  uv run download_images.py --out /Volumes/Ext/dqi   # another disk
  uv run download_images.py --size largeimages images thumbnails
  uv run download_images.py --only 1067 860
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent
ED_DIR = ROOT / "data" / "editions"
MANIFEST = ROOT / "data" / "images_manifest.csv"
FIELDS = ["edition_key", "edition_id", "sequence", "filename", "size", "local_path",
          "source_url", "status", "bytes", "sha256", "content_type"]

_lock = threading.Lock()
_rate = threading.Lock()
_last = [0.0]
_tls = threading.local()


def get(url: str, delay: float) -> tuple[int, requests.Response | None]:
    if not hasattr(_tls, "s"):
        _tls.s = requests.Session()
        _tls.s.headers["User-Agent"] = "dqi-archive-harvester/1.0 (library migration)"
    status = 0
    for attempt in range(5):
        with _rate:
            w = _last[0] + delay - time.time()
            if w > 0:
                time.sleep(w)
            _last[0] = time.time()
        try:
            r = _tls.s.get(url, timeout=120)
            status = r.status_code
            if status == 200 and r.headers.get("content-type", "").startswith("image"):
                return status, r
            if status == 404:
                return status, None
        except requests.RequestException:
            pass
        time.sleep(2 ** attempt)
    return status, None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(ROOT / "images"))
    ap.add_argument("--size", nargs="+", choices=["largeimages", "images", "thumbnails"],
                    default=["largeimages"])
    ap.add_argument("--only", nargs="*", help="edition ids/keys")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--delay", type=float, default=0.1)
    ap.add_argument("--retry-missing", action="store_true", help="retry entries logged as missing")
    ap.add_argument("--fallback-for-missing", metavar="SIZE", choices=["images", "thumbnails"],
                    help="fetch only SIZE, and only for images whose largeimages file was missing")
    args = ap.parse_args()
    out = Path(args.out)

    done: set[tuple[str, str, str]] = set()
    large_missing: set[tuple[str, str]] = set()
    if MANIFEST.exists():
        with open(MANIFEST, newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                if r["status"] == "ok" or not args.retry_missing:
                    done.add((r["edition_key"], r["sequence"], r["size"]))
                if r["size"] == "largeimages" and r["status"] != "ok":
                    large_missing.add((r["edition_key"], r["sequence"]))
    if args.fallback_for_missing:
        args.size = [args.fallback_for_missing]
    new = not MANIFEST.exists()
    mf = open(MANIFEST, "a", newline="", encoding="utf-8")
    w = csv.DictWriter(mf, fieldnames=FIELDS)
    if new:
        w.writeheader()

    jobs = []
    for p in sorted(ED_DIR.glob("*.json")):
        ed = json.loads(p.read_text(encoding="utf-8"))
        if args.only and ed["edition_key"] not in args.only:
            continue
        for img in ed.get("images", []):
            if args.fallback_for_missing and (ed["edition_key"], str(img["sequence"])) not in large_missing:
                continue
            for size in args.size:
                if (ed["edition_key"], str(img["sequence"]), size) not in done:
                    jobs.append((ed, img, size))
    print(f"{len(jobs)} files to fetch -> {out}", file=sys.stderr)

    def work(ed: dict, img: dict, size: str) -> dict:
        url = img["urls"][size]
        rel = Path(size) / ed["edition_id"] / img["filename"]
        row = {"edition_key": ed["edition_key"], "edition_id": ed["edition_id"],
               "sequence": img["sequence"], "filename": img["filename"], "size": size,
               "local_path": str(rel), "source_url": url}
        status, r = get(url, args.delay)
        if r is None:
            return row | {"status": f"missing ({status})"}
        dest = out / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(dest.name + ".part")
        tmp.write_bytes(r.content)
        tmp.replace(dest)
        return row | {"status": "ok", "bytes": len(r.content),
                      "sha256": hashlib.sha256(r.content).hexdigest(),
                      "content_type": r.headers.get("content-type", "")}

    n = miss = 0
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for f in as_completed([pool.submit(work, *j) for j in jobs]):
            try:
                row = f.result()
            except Exception as ex:
                print(f"ERROR {ex}", file=sys.stderr)
                continue
            with _lock:
                w.writerow(row)
                mf.flush()
            n += 1
            if row["status"] != "ok":
                miss += 1
                print(f"MISSING {row['source_url']} {row['status']}", file=sys.stderr)
            if n % 250 == 0:
                print(f"{n}/{len(jobs)}", file=sys.stderr)
    mf.close()
    print(f"done: {n - miss} ok, {miss} missing", file=sys.stderr)


if __name__ == "__main__":
    main()
