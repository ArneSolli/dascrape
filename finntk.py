#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Hentar teljekretsar (tkid) frå Digitalarkivet for alle transkriberte kjelder.

Forbetringar frå tidlegare versjon:
- Filtrerer ut kjelder som berre er skanna (krev `urltrans` eller `format != 'scan'`).
- Brukar `requests.Session` med retry og eksplisitt feilhandtering (ingen stille dropp av sider).
- Trekkjer ut `tknr` frå `span.de-emphasized` og `tknavn` frå resten av lenkjeteksten
  (i staden for fast kutting på 3 teikn).
- Hentar `Se skannet versjon`-lenkja (`ft...`/`fs...`) frå teljekretssida og legg til
  `scanid` og `urlscan` i `tkid.csv` for å kople teljekrets-ID og bilete-ID.
- Kontrollerer at ingen transkriberte kjelder gir 0 teljekretsar eller feilar, og skriv atomisk via `.tmp`.
- Støttar versjonert katalog via `--versjon` (standard `v03`).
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

DISTRICTS_URL = "https://www.digitalarkivet.no/census/related/districts/{kid}"
UA = "UrbGIS-DataExt/1.0"
TKID_RE = re.compile(r"(tf\d{14})")
SCAN_ID_RE = re.compile(r"https?://media\.digitalarkivet\.no/(f[a-z]\d+)")

_thread_local = threading.local()


def get_session() -> requests.Session:
    """Returnerer ein tråd-lokal requests.Session med User-Agent."""
    if not hasattr(_thread_local, "session"):
        s = requests.Session()
        s.headers.update({"User-Agent": UA})
        _thread_local.session = s
    return _thread_local.session


def fetch_with_retry(url: str, params: dict | None = None, retries: int = 6, pause: float = 0.0) -> requests.Response:
    """Hentar ein URL med retry og eksponentiell backoff ved nettverksfeil / HTTP 429."""
    session = get_session()
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            if pause > 0:
                time.sleep(pause)
            resp = session.get(url, params=params, timeout=20)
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
    raise RuntimeError(f"Klarte ikkje å hente {url} ({params}): {last_err}")


def fetch_districts_for_kid(row: dict, pause: float = 0.0) -> tuple[str, list[dict]]:
    """Hentar alle teljekretsar for éin kjelde-ID."""
    kid = row["kid"]
    knr = row.get("knr", "")
    source_url = row.get("url", "")

    districts = []
    seen_tkids = set()
    page = 1

    while True:
        resp = fetch_with_retry(DISTRICTS_URL.format(kid=kid), {"page": page}, pause=pause)
        data = resp.json()
        view = data.get("view") or ""
        if view:
            soup = BeautifulSoup(view, "lxml")
            for a in soup.select("h4 a[href], a[href*='/census/district/']"):
                hr = a.get("href", "").strip()
                m = TKID_RE.search(hr)
                if not m:
                    continue
                tkid = m.group(1)
                if tkid in seen_tkids:
                    continue
                seen_tkids.add(tkid)

                num_span = a.select_one("span.de-emphasized")
                if num_span:
                    tknr = num_span.get_text(strip=True)
                    num_span.extract()
                    tknavn = re.sub(r"\s+", " ", a.get_text(" ", strip=True)).strip()
                else:
                    full_txt = re.sub(r"\s+", " ", a.get_text(" ", strip=True)).strip()
                    parts = full_txt.split(" ", 1)
                    tknr = parts[0] if len(parts) > 1 and parts[0].isdigit() else ""
                    tknavn = parts[1] if tknr and len(parts) > 1 else full_txt

                districts.append(
                    {
                        "tkid": tkid,
                        "knr": knr,
                        "kid": kid,
                        "url": hr,
                        "urltext": source_url,
                        "ant": "0",
                        "tknr": tknr,
                        "tknavn": tknavn,
                        "scanid": "",
                        "urlscan": "",
                    }
                )

        if not data.get("nextPage"):
            break
        page += 1

    return kid, districts


def fetch_scan_link(district_url: str, pause: float = 0.0) -> tuple[str, str]:
    """Hentar `Se skannet versjon`-lenkja (`scanid`, `urlscan`) frå teljekretssida."""
    resp = fetch_with_retry(district_url, pause=pause)
    soup = BeautifulSoup(resp.text, "lxml")
    for a in soup.select('a[href*="media.digitalarkivet.no/"]'):
        href = a.get("href", "").strip()
        m = SCAN_ID_RE.match(href)
        if m:
            return m.group(1), href
    return "", ""


def is_transcribed(row: dict) -> bool:
    """Returnerer True berre for kjelder som har transkribert utgåve."""
    if "urltrans" in row:
        return bool(row["urltrans"].strip())
    return row.get("format", "").strip() != "scan"


def process_districts(
    aar: str,
    datadir: str,
    versjon: str,
    infil_name: str,
    utfil_name: str,
    workers: int = 8,
    pause: float = 0.0,
    skip_scan: bool = False,
) -> int:
    base_dir = Path(datadir) / aar
    if versjon:
        base_dir = base_dir / versjon
    input_file = base_dir / infil_name
    output_file = base_dir / utfil_name

    if not input_file.exists():
        print(f"FEIL: Fann ikkje inndatafil {input_file}", file=sys.stderr)
        return 1

    base_dir.mkdir(parents=True, exist_ok=True)

    with open(input_file, "r", encoding="utf-8", newline="") as f:
        all_sources = list(csv.DictReader(f, delimiter="\t"))

    trans_sources = [r for r in all_sources if is_transcribed(r)]
    skipped = len(all_sources) - len(trans_sources)

    print(f"Startar henting av teljekretsar for år {aar} ({base_dir})")
    print(f"Kjelder i {infil_name}: {len(all_sources)} totalt, {len(trans_sources)} transkriberte, {skipped} berre skanna (hoppar over)")

    results_by_kid: dict[str, list[dict]] = {}
    errors: list[tuple[str, str]] = []
    empty_kids: list[str] = []

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        future_to_kid = {pool.submit(fetch_districts_for_kid, row, pause): row["kid"] for row in trans_sources}
        done_count = 0
        for fut in as_completed(future_to_kid):
            kid = future_to_kid[fut]
            done_count += 1
            try:
                _, districts = fut.result()
                results_by_kid[kid] = districts
                if not districts:
                    empty_kids.append(kid)
            except Exception as exc:
                errors.append((kid, str(exc)))
            if done_count % 100 == 0 or done_count == len(trans_sources):
                total_so_far = sum(len(v) for v in results_by_kid.values())
                print(f"  Kjelder: {done_count}/{len(trans_sources)} ({total_so_far} teljekretsar)...")

    if errors:
        print(f"FEIL: {len(errors)} kjelder feila:", file=sys.stderr)
        for kid, msg in errors[:10]:
            print(f"  kid {kid}: {msg}", file=sys.stderr)
        return 1

    ordered_rows = []
    for row in trans_sources:
        ordered_rows.extend(results_by_kid.get(row["kid"], []))

    if not skip_scan:
        print(f"Hentar skanna bilete-lenkje for {len(ordered_rows)} teljekretsar...")
        scan_errors: list[tuple[str, str]] = []
        with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            fut_to_idx = {
                pool.submit(fetch_scan_link, d["url"], pause): idx
                for idx, d in enumerate(ordered_rows)
            }
            done_scans = 0
            for fut in as_completed(fut_to_idx):
                idx = fut_to_idx[fut]
                done_scans += 1
                try:
                    scanid, urlscan = fut.result()
                    ordered_rows[idx]["scanid"] = scanid
                    ordered_rows[idx]["urlscan"] = urlscan
                except Exception as exc:
                    scan_errors.append((ordered_rows[idx]["tkid"], str(exc)))
                if done_scans % 500 == 0 or done_scans == len(ordered_rows):
                    print(f"  Biletelenkjer: {done_scans}/{len(ordered_rows)}...")

        if scan_errors:
            print(f"FEIL: {len(scan_errors)} teljekretsar feila ved henting av biletelenkje:", file=sys.stderr)
            for tkid, msg in scan_errors[:10]:
                print(f"  tkid {tkid}: {msg}", file=sys.stderr)
            return 1

    tmp_file = output_file.with_suffix(output_file.suffix + ".tmp")
    fieldnames = ["tkid", "knr", "kid", "url", "urltext", "ant", "tknr", "tknavn", "scanid", "urlscan"]
    with open(tmp_file, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, delimiter="\t", lineterminator="\n")
        writer.writeheader()
        writer.writerows(ordered_rows)
    tmp_file.replace(output_file)

    with_scan = sum(1 for r in ordered_rows if r["scanid"])
    print("-" * 40)
    print(f"Ferdig! Lagra {len(ordered_rows)} teljekretsar frå {len(trans_sources)} kjelder i {output_file}")
    print(f"  Teljekretsar med kopla bilete-ID (scanid): {with_scan}/{len(ordered_rows)}")
    if empty_kids:
        print(f"ÅTVARING: {len(empty_kids)} transkriberte kjelder gav 0 teljekretsar: {empty_kids[:10]}", file=sys.stderr)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Hentar teljekretsar (tkid) og koplar til bilete-ID frå Digitalarkivet.")
    parser.add_argument("--aar", type=str, default="1920", help="Folketeljingsår (t.d. 1920)")
    parser.add_argument("--datadir", type=str, default="/home/arne/censhwr/dadata", help="Hovudmappe for data")
    parser.add_argument("--versjon", type=str, default="v03", help="Versjonsmappe under årskatalog (t.d. v03)")
    parser.add_argument("--infil", type=str, default="kidtab.csv", help="Namn på inputfil (default: kidtab.csv)")
    parser.add_argument("--utfil", type=str, default="tkid.csv", help="Namn på outputfil (default: tkid.csv)")
    parser.add_argument("--workers", type=int, default=4, help="Tal på parallelle trådar (default: 4)")
    parser.add_argument("--pause", type=float, default=0.1, help="Pause i sekund før kvart kall (default: 0.1)")
    parser.add_argument("--skip-scan", action="store_true", help="Hopp over henting av biletelenkje per teljekrets")

    args = parser.parse_args()
    return process_districts(
        aar=args.aar,
        datadir=args.datadir,
        versjon=args.versjon,
        infil_name=args.infil,
        utfil_name=args.utfil,
        workers=args.workers,
        pause=args.pause,
        skip_scan=args.skip_scan,
    )


if __name__ == "__main__":
    sys.exit(main())
