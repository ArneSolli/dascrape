#!/usr/bin/env python3
# -*- coding: utf-8 -*-
r"""Lastar ned skanna bilete frå Digitalarkivet basert på `scanrefs.csv`.

Standardkategoriar: `hovedliste`, `sammendrag`, `kretslister` og `skipslister` (tunge kategoriar som
`huslister`, `husholdningslister`, `hus_og_husholdningslister` og `personsedler` er
haldne utanfor som standard, men kan takast med via `--kategorier`).

Bilda blir lagra i `<utdir>/<kommunenr>/<kategori>/<kildeid>_s<side>_<ftid>.jpg`,
der URL-en til biletet blir henta frå `<meta property="og:image" content="...">` på
kvar `/view/<kildeid>/<side>`-side. Eksisterande filer blir hoppa over ved ny køyring.
"""
import argparse
import csv
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests
from bs4 import BeautifulSoup

VIEW_URL = "https://media.digitalarkivet.no/view/{kid}/{side}"
UA = "UrbGIS-DataExt/1.0"
FTID_RE = re.compile(r"no-[a-z0-9]+-(f[a-z]\d+)\.", re.IGNORECASE)
FTID_FALLBACK_RE = re.compile(r"(f[a-z]\d{10,})", re.IGNORECASE)

DEFAULT_KATEGORIAR = ["hovedliste", "sammendrag", "kretslister", "skipslister"]

_thread_local = threading.local()


def get_session() -> requests.Session:
    if not hasattr(_thread_local, "session"):
        s = requests.Session()
        s.headers.update({"User-Agent": UA})
        _thread_local.session = s
    return _thread_local.session


def fetch_with_retry(url: str, retries: int = 6, pause: float = 0.1, stream: bool = False) -> requests.Response:
    """Hentar ein URL med retry og eksponentiell backoff ved nettverksfeil / HTTP 429."""
    session = get_session()
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            if pause > 0:
                time.sleep(pause)
            resp = session.get(url, allow_redirects=True, timeout=30, stream=stream)
            if resp.status_code in (429, 502, 503, 504):
                retry_after = resp.headers.get("Retry-After")
                wait_s = float(retry_after) if retry_after and retry_after.isdigit() else min(30.0, 2.0 ** attempt)
                last_err = requests.HTTPError(f"{resp.status_code} for {url}", response=resp)
                resp.close()
                if attempt < retries:
                    time.sleep(wait_s)
                    continue
            resp.raise_for_status()
            return resp
        except requests.RequestException as err:
            last_err = err
            if attempt < retries:
                time.sleep(min(20.0, 1.5 * attempt))
    raise RuntimeError(f"Klarte ikkje å hente {url}: {last_err}")


def extract_og_image(html_text: str) -> tuple[str, str]:
    """Returnerer (image_url, ftid) frå `<meta property="og:image">`."""
    soup = BeautifulSoup(html_text, "lxml")
    meta = soup.select_one('meta[property="og:image"][content]')
    if not meta:
        return "", ""
    img_url = meta.get("content", "").strip()
    m = FTID_RE.search(img_url) or FTID_FALLBACK_RE.search(img_url)
    ftid = m.group(1) if m else ""
    return img_url, ftid


def download_page(task: tuple[str, str, str, int, Path], pause: float = 0.1) -> str:
    """Lastar ned éi side til `<out_dir>/<kid>_s<side:04d>_<ftid>.jpg`. Returnerer status."""
    knr, kategori, kid, side, out_dir = task
    out_dir.mkdir(parents=True, exist_ok=True)

    prefix = f"{kid}_s{side:04d}_"
    existing = [p for p in out_dir.glob(f"{prefix}*.jpg") if p.stat().st_size > 0]
    if existing:
        return "skipped"

    vurl = VIEW_URL.format(kid=kid, side=side)
    vresp = fetch_with_retry(vurl, pause=pause)
    img_url, ftid = extract_og_image(vresp.text)
    if not img_url:
        raise RuntimeError(f"Fann ikkje og:image på {vurl}")

    fname = f"{kid}_s{side:04d}_{ftid or 'ukjent'}.jpg"
    target = out_dir / fname
    tmp = out_dir / f".{fname}.tmp"

    iresp = fetch_with_retry(img_url, pause=pause, stream=True)
    try:
        with open(tmp, "wb") as f:
            for chunk in iresp.iter_content(chunk_size=65536):
                if chunk:
                    f.write(chunk)
    finally:
        iresp.close()

    if tmp.stat().st_size == 0:
        tmp.unlink(missing_ok=True)
        raise RuntimeError(f"Tom biletfil frå {img_url}")

    tmp.replace(target)
    return "downloaded"


def build_tasks(
    scanrefs_path: Path,
    out_root: Path,
    kategorier: set[str],
    knr_filter: set[str] | None,
) -> list[tuple[str, str, str, int, Path]]:
    tasks: list[tuple[str, str, str, int, Path]] = []
    seen: set[tuple[str, str, str, int]] = set()

    with open(scanrefs_path, "r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f, delimiter="\t"):
            kat = (row.get("kategori") or "").strip()
            if kat not in kategorier:
                continue
            knr = (row.get("knr") or "").strip() or "ukjent"
            if knr_filter and knr not in knr_filter:
                continue
            kid = (row.get("kildeid") or "").strip()
            start_str = (row.get("Startside") or "").strip()
            slutt_str = (row.get("sluttside") or "").strip()
            if not kid or not start_str.isdigit():
                continue

            start = int(start_str)
            slutt = int(slutt_str) if slutt_str.isdigit() else start + 1
            end = max(start + 1, slutt)

            out_dir = out_root / knr / kat
            for side in range(start, end):
                key = (knr, kat, kid, side)
                if key in seen:
                    continue
                seen.add(key)
                tasks.append((knr, kat, kid, side, out_dir))
    return tasks


def main() -> int:
    parser = argparse.ArgumentParser(description="Lastar ned bilete frå Digitalarkivet ut frå scanrefs.csv.")
    parser.add_argument("--aar", type=str, default="1920", help="Folketeljingsår (t.d. 1920)")
    parser.add_argument("--datadir", type=str, default="/home/arne/censhwr/dadata", help="Hovudmappe for data")
    parser.add_argument("--versjon", type=str, default="v03", help="Versjonsmappe under årskatalog (t.d. v03)")
    parser.add_argument("--infil", type=str, default="scanrefs.csv", help="Namn på scanrefs-fil (default: scanrefs.csv)")
    parser.add_argument("--utdir", type=str, default="", help="Rotmappe for bilete (default: <datadir>/<aar>/<versjon>/bilder)")
    parser.add_argument(
        "--kategorier",
        nargs="+",
        default=DEFAULT_KATEGORIAR,
        help="Kategoriar som skal lastast ned (default: hovedliste sammendrag kretslister skipslister)",
    )
    parser.add_argument("--knr", nargs="*", default=None, help="Valfritt filter på kommunenr (t.d. 0101 0102)")
    parser.add_argument("--workers", type=int, default=3, help="Tal på parallelle trådar (default: 3)")
    parser.add_argument("--pause", type=float, default=0.1, help="Pause i sekund før kvart kall (default: 0.1)")
    parser.add_argument("--dry-run", action="store_true", help="Vis berre talet på sider utan å laste ned")

    args = parser.parse_args()
    base_dir = Path(args.datadir) / args.aar
    if args.versjon:
        base_dir = base_dir / args.versjon
    scanrefs_path = base_dir / args.infil
    out_root = Path(args.utdir) if args.utdir else (base_dir / "bilder")

    if not scanrefs_path.exists():
        print(f"FEIL: Fann ikkje {scanrefs_path}", file=sys.stderr)
        return 1

    kat_set = set(args.kategorier)
    knr_set = set(args.knr) if args.knr else None
    tasks = build_tasks(scanrefs_path, out_root, kat_set, knr_set)

    print(f"Kjelde: {scanrefs_path}")
    print(f"Utmappe: {out_root}")
    print(f"Kategoriar: {', '.join(sorted(kat_set))}")
    if knr_set:
        print(f"Kommunefilter: {', '.join(sorted(knr_set))}")
    print(f"Totalt tal på biletsider: {len(tasks)}")

    if args.dry_run:
        return 0

    downloaded = skipped = errors = 0
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        futs = {pool.submit(download_page, t, args.pause): t for t in tasks}
        done = 0
        for fut in as_completed(futs):
            done += 1
            t = futs[fut]
            try:
                res = fut.result()
                if res == "downloaded":
                    downloaded += 1
                else:
                    skipped += 1
            except Exception as exc:
                errors += 1
                if errors <= 20:
                    print(f"  Feil for {t[0]}/{t[1]} kid={t[2]} s.{t[3]}: {exc}", file=sys.stderr)
            if done % 250 == 0 or done == len(tasks):
                print(f"  Framdrift: {done}/{len(tasks)} (lasta ned: {downloaded}, hoppa over: {skipped}, feil: {errors})")

    print("-" * 40)
    print(f"Ferdig! Lasta ned: {downloaded}, hoppa over (finst frå før): {skipped}, feil: {errors}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
