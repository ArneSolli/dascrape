#!/usr/bin/env python3
# -*- coding: utf-8 -*-
r"""Koplar kommunenummer (`kommunenr`) til `ftid` for Hovedliste på Digitalarkivet.

Les `kidtab.csv`, slår opp `https://media.digitalarkivet.no/ft/contents/<kid>` for kvar
transkribert kjelde, finn rada med «Hovedliste», følgjer `/view/<kid>/<side>` og hentar
`ftid` (t.d. `ft10101601250932` / `fs...`) frå `<meta property="og:image" content="...">`.

Skriv `komm<aar>.csv` (t.d. `komm1920.csv`) til versjonskatalogen.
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

CONTENTS_URL = "https://media.digitalarkivet.no/ft/contents/{kid}"
UA = "UrbGIS-DataExt/1.0"
FTID_RE = re.compile(r"no-[a-z0-9]+-(f[a-z]\d+)\.", re.IGNORECASE)
FTID_FALLBACK_RE = re.compile(r"(f[a-z]\d{10,})", re.IGNORECASE)

FIELDNAMES = [
    "kommunenr",
    "kommunenamn",
    "kildeid",
    "ftid",
    "view_url",
    "og_image",
    "radtekst",
]

_thread_local = threading.local()


def get_session() -> requests.Session:
    if not hasattr(_thread_local, "session"):
        s = requests.Session()
        s.headers.update({"User-Agent": UA})
        _thread_local.session = s
    return _thread_local.session


def fetch_with_retry(url: str, retries: int = 6, pause: float = 0.1) -> requests.Response:
    """Hentar ein URL med retry og eksponentiell backoff ved nettverksfeil / HTTP 429."""
    session = get_session()
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            if pause > 0:
                time.sleep(pause)
            resp = session.get(url, allow_redirects=True, timeout=20)
            if resp.status_code in (429, 502, 503, 504):
                retry_after = resp.headers.get("Retry-After")
                wait_s = float(retry_after) if retry_after and retry_after.isdigit() else min(30.0, 2.0 ** attempt)
                last_err = requests.HTTPError(f"{resp.status_code} for {url}", response=resp)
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


def extract_ftid_from_meta(soup: BeautifulSoup) -> tuple[str, str]:
    """Hentar (ftid, og_image_content) frå `<meta property="og:image">`."""
    meta = soup.select_one('meta[property="og:image"][content]')
    if not meta:
        return "", ""
    content = meta.get("content", "").strip()
    m = FTID_RE.search(content) or FTID_FALLBACK_RE.search(content)
    return (m.group(1) if m else ""), content


def fetch_hovedliste_for_kid(row: dict, pause: float = 0.1) -> dict:
    """Finn Hovedliste-rada og tilhøyrande `ftid` for éi kjelde."""
    kid = row["kid"]
    knr = row.get("knr", "")
    knamn = row.get("knamn", "")

    resp = fetch_with_retry(CONTENTS_URL.format(kid=kid), pause=pause)
    soup = BeautifulSoup(resp.text, "lxml")

    view_url = ""
    radtekst = ""
    for tr in soup.select("tr"):
        txt = re.sub(r"\s+", " ", tr.get_text(" ", strip=True)).strip()
        if "hovedliste" in txt.lower() or "hovudliste" in txt.lower():
            a = tr.select_one('a[href*="/view/"]') or tr.select_one("a[href]")
            if a:
                view_url = a.get("href", "").strip()
                radtekst = txt
                break

    ftid = ""
    og_image = ""
    if view_url:
        vresp = fetch_with_retry(view_url, pause=pause)
        vsoup = BeautifulSoup(vresp.text, "lxml")
        ftid, og_image = extract_ftid_from_meta(vsoup)

    return {
        "kommunenr": knr,
        "kommunenamn": knamn,
        "kildeid": kid,
        "ftid": ftid,
        "view_url": view_url,
        "og_image": og_image,
        "radtekst": radtekst,
    }


def is_transcribed(row: dict) -> bool:
    if "urltrans" in row:
        return bool(row["urltrans"].strip())
    return row.get("format", "").strip() != "scan"


def process_komm(
    aar: str,
    datadir: str,
    versjon: str,
    infil_name: str,
    utfil_name: str,
    alle: bool = False,
    workers: int = 4,
    pause: float = 0.1,
) -> int:
    base_dir = Path(datadir) / aar
    if versjon:
        base_dir = base_dir / versjon
    input_file = base_dir / infil_name
    output_file = base_dir / (utfil_name or f"komm{aar}.csv")

    if not input_file.exists():
        print(f"FEIL: Fann ikkje inndatafil {input_file}", file=sys.stderr)
        return 1

    with open(input_file, "r", encoding="utf-8", newline="") as f:
        all_rows = list(csv.DictReader(f, delimiter="\t"))

    sources = all_rows if alle else [r for r in all_rows if is_transcribed(r)]
    print(f"Startar henting av Hovedliste-ftid for år {aar} ({base_dir})")
    print(f"Kjelder som blir sjekka: {len(sources)} (av {len(all_rows)} i {infil_name})")

    results_by_kid: dict[str, dict] = {}
    errors: list[tuple[str, str]] = []

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        fut_to_kid = {pool.submit(fetch_hovedliste_for_kid, r, pause): r["kid"] for r in sources}
        done_count = 0
        for fut in as_completed(fut_to_kid):
            kid = fut_to_kid[fut]
            done_count += 1
            try:
                results_by_kid[kid] = fut.result()
            except Exception as exc:
                errors.append((kid, str(exc)))
            if done_count % 100 == 0 or done_count == len(sources):
                med_ftid = sum(1 for v in results_by_kid.values() if v.get("ftid"))
                print(f"  Prosessert {done_count}/{len(sources)} kjelder ({med_ftid} med ftid)...")

    if errors:
        print(f"FEIL: {len(errors)} kjelder feila:", file=sys.stderr)
        for kid, msg in errors[:10]:
            print(f"  kid {kid}: {msg}", file=sys.stderr)
        return 1

    ordered = [results_by_kid[r["kid"]] for r in sources]
    tmp_file = output_file.with_suffix(output_file.suffix + ".tmp")
    with open(tmp_file, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES, delimiter="\t", lineterminator="\n")
        writer.writeheader()
        writer.writerows(ordered)
    tmp_file.replace(output_file)

    med_ftid = sum(1 for r in ordered if r["ftid"])
    utan_hovedliste = [r["kildeid"] for r in ordered if not r["view_url"]]
    print("-" * 40)
    print(f"Ferdig! Lagra {len(ordered)} rader i {output_file}")
    print(f"  Kjelder med Hovedliste + ftid: {med_ftid}/{len(ordered)}")
    if utan_hovedliste:
        print(f"  Kjelder utan «Hovedliste»-rad ({len(utan_hovedliste)}): {utan_hovedliste[:15]}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Koplar kommunenr til Hovedliste-ftid frå Digitalarkivet.")
    parser.add_argument("--aar", type=str, default="1920", help="Folketeljingsår (t.d. 1920)")
    parser.add_argument("--datadir", type=str, default="/home/arne/censhwr/dadata", help="Hovudmappe for data")
    parser.add_argument("--versjon", type=str, default="v03", help="Versjonsmappe under årskatalog (t.d. v03)")
    parser.add_argument("--infil", type=str, default="kidtab.csv", help="Namn på inputfil (default: kidtab.csv)")
    parser.add_argument("--utfil", type=str, default="", help="Namn på outputfil (default: komm<aar>.csv)")
    parser.add_argument("--alle", action="store_true", help="Ta med kjelder som berre er skanna òg")
    parser.add_argument("--workers", type=int, default=4, help="Tal på parallelle trådar (default: 4)")
    parser.add_argument("--pause", type=float, default=0.1, help="Pause i sekund før kvart kall (default: 0.1)")

    args = parser.parse_args()
    return process_komm(
        aar=args.aar,
        datadir=args.datadir,
        versjon=args.versjon,
        infil_name=args.infil,
        utfil_name=args.utfil,
        alle=args.alle,
        workers=args.workers,
        pause=args.pause,
    )


if __name__ == "__main__":
    sys.exit(main())
