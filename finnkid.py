#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Hentar alle kjelde-ID-ar for ei folketeljing frå Digitalarkivet.

Forbetringar frå tidlegare versjon:
- Hentar alle kjelder (både transkriberte og berre skanna) som standard (`--format ''`),
  slik at ingen kjelder fell utanfor.
- Les kvar `div.unit` og tek vare på både skanna lenkje (`urlscan`) og transkribert lenkje (`urltrans`),
  samt format (`tab+scan`, `scan`, `tab`).
- Brukar regex for å trekkje ut `knr` og `knamn` i staden for faste strengposisjonar.
- Rettar sidetal-utrekninga `(antk + 49) // 50`, legg inn retry ved nettverksfeil, og
  kontrollerer at talet på henta kjelder stemmer med `data-hits` frå Digitalarkivet.
- Støttar versjonert utdatakatalog via `--versjon` (t.d. `v03`).
"""
import argparse
import csv
import re
import sys
import time
from pathlib import Path

import requests
from bs4 import BeautifulSoup

ARCHIVE_KEYS = {
    "1801": "13",
    "1865": "7",
    "1875": "5",
    "1891": "3",
    "1900": "2",
    "1910": "19",
    "1920": "18",
}

BASE_URL = "https://www.digitalarkivet.no/search/sources"
PER_PAGE = 50
UA = "UrbGIS-DataExt/1.0"
KNR_RE = re.compile(r"Folketelling(?:a)?\s+\d{4}\s+for\s+(\d{4})\s+(.+)", re.IGNORECASE)


def fetch_page(session: requests.Session, params: dict, retries: int = 3, pause: float = 0.0) -> BeautifulSoup:
    """Hentar éi søkjeside frå Digitalarkivet med enkle retry ved nettverksfeil."""
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            if pause > 0:
                time.sleep(pause)
            resp = session.get(BASE_URL, params=params, timeout=20)
            resp.raise_for_status()
            return BeautifulSoup(resp.text, "lxml")
        except requests.RequestException as err:
            last_err = err
            if attempt < retries:
                time.sleep(1.5 * attempt)
    raise RuntimeError(f"Klarte ikkje å hente side {params.get('page')}: {last_err}")


def parse_units(soup: BeautifulSoup) -> list[dict]:
    """Trekkjer ut alle kjelder (`div.unit`) frå ei søkjeside."""
    rows = []
    for unit in soup.select("div.unit"):
        a_name = unit.select_one('div.name a[href*="/source/"]')
        if not a_name:
            continue

        href = a_name["href"].strip()
        kid = href.rsplit("/", 1)[-1]
        txt = a_name.get_text(strip=True)

        match = KNR_RE.match(txt)
        if match:
            knr = match.group(1)
            knamn = match.group(2).strip()
        else:
            knr = ""
            knamn = txt

        a_scan = unit.select_one("div.scanned a[href]")
        a_trans = unit.select_one("div.transcribed a[href]")
        urlscan = a_scan["href"].strip() if a_scan else ""
        urltrans = a_trans["href"].strip() if a_trans else ""

        if urltrans and urlscan:
            fmt = "tab+scan"
        elif urltrans:
            fmt = "tab"
        elif urlscan:
            fmt = "scan"
        else:
            fmt = ""

        rows.append(
            {
                "kid": kid,
                "knr": knr,
                "knamn": knamn,
                "url": href,
                "urltext": txt,
                "format": fmt,
                "urltrans": urltrans,
                "urlscan": urlscan,
            }
        )
    return rows


def get_kilde_ids(datadir: str, aar: str, otfil: str, versjon: str = "", fmt: str = "", pause: float = 0.1) -> int:
    """Hentar alle kjelde-ID-ar for eit teljingsår og skriv til tab-separert CSV."""
    key = ARCHIVE_KEYS.get(aar)
    if not key:
        raise ValueError(f"Ukjent årstal {aar!r}. Gyldige år: {', '.join(sorted(ARCHIVE_KEYS))}")

    target_dir = Path(datadir) / aar
    if versjon:
        target_dir = target_dir / versjon
    target_dir.mkdir(parents=True, exist_ok=True)
    utfn = target_dir / otfil

    params_base = {
        "s": "",
        "from": "",
        "to": "",
        "format": fmt,
        "archive_key": "",
        "jt[]": key,
    }

    print(f"Startar henting for år {aar} (format={fmt or 'alle'})...")
    print(f"Lagrar til: {utfn}")

    session = requests.Session()
    session.headers.update({"User-Agent": UA})

    soup_first = fetch_page(session, {**params_base, "page": 1}, pause=pause)
    hits_tag = soup_first.select_one("span[data-hits]")
    if not hits_tag:
        raise RuntimeError(f"Fann ingen treff-teljar (span[data-hits]) for år {aar}.")

    antk = int(hits_tag["data-hits"])
    mpage = (antk + PER_PAGE - 1) // PER_PAGE
    print(f"Fann {antk} kjelder på {mpage} sider.")

    all_rows = []
    seen_kids = set()

    for page in range(1, mpage + 1):
        soup = soup_first if page == 1 else fetch_page(session, {**params_base, "page": page}, pause=pause)
        page_rows = parse_units(soup)
        for row in page_rows:
            if row["kid"] in seen_kids:
                print(f"Åtvaring: duplikat kid {row['kid']} på side {page}", file=sys.stderr)
                continue
            seen_kids.add(row["kid"])
            all_rows.append(row)
        print(f"  Side {page}/{mpage} ferdig. ({len(all_rows)}/{antk} kjelder)")

    tmp_utfn = utfn.with_suffix(utfn.suffix + ".tmp")
    fieldnames = ["kid", "knr", "knamn", "url", "urltext", "format", "urltrans", "urlscan"]
    with open(tmp_utfn, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, delimiter="\t", lineterminator="\n")
        writer.writeheader()
        writer.writerows(all_rows)
    tmp_utfn.replace(utfn)

    n_tab = sum(1 for r in all_rows if r["urltrans"])
    n_scan = sum(1 for r in all_rows if r["urlscan"])
    n_only_scan = sum(1 for r in all_rows if r["urlscan"] and not r["urltrans"])
    print("-" * 40)
    print(f"Ferdig! Totalt {len(all_rows)} kjelder lagra i {utfn}")
    print(f"  Transkriberte: {n_tab}, Skanna: {n_scan}, Berre skanna: {n_only_scan}")

    if len(all_rows) != antk:
        print(f"ÅTVARING: Forventa {antk} kjelder frå data-hits, men fekk {len(all_rows)}!", file=sys.stderr)
        return 1
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Hentar kjelde-ID-ar frå Digitalarkivet til årskatalogar.")
    parser.add_argument("--datadir", type=str, default="/home/arne/censhwr/dadata", help="Hovudmappe for data")
    parser.add_argument("--aar", type=str, default="1920", help="Årstal (t.d. 1891, 1900, 1910, 1920)")
    parser.add_argument("--versjon", type=str, default="v03", help="Versjonsmappe under årskatalog (t.d. v03, tom for inga)")
    parser.add_argument("--otfil", type=str, default="kidtab.csv", help="Namn på utfil (t.d. kidtab.csv)")
    parser.add_argument("--format", type=str, default="", help="Digitalarkivet format-filter (tom = alle, eller 'tab_ftr', 'scan')")
    parser.add_argument("--pause", type=float, default=0.1, help="Pause i sekund mellom sidekall (default: 0.1)")

    args = parser.parse_args()
    return get_kilde_ids(
        datadir=args.datadir,
        aar=args.aar,
        otfil=args.otfil,
        versjon=args.versjon,
        fmt=args.format,
        pause=args.pause,
    )


if __name__ == "__main__":
    sys.exit(main())
