#!/usr/bin/env python3
# -*- coding: utf-8 -*-
r"""Hentar bustader (`bfid` på land, `gfid` i by) frå Digitalarkivet basert på `tkid.csv`.

Forbetringar frå tidlegare versjon:
- Brukar dei rette endepunkta `census/related/rural-residences/{tkid}` (herad) og
  `census/related/urban-residences/{tkid}` (by), med automatisk fallback dersom
  første endepunkt gir 404 eller 0 treff.
- Rettar regex til `[bg]f\d+` (tidlegare `[bg]f\d{16}` matcha ikkje 14-sifra ID-ar).
- Trekkjer ut `bnr` frå `span.de-emphasized` og `bnavn` frå resten av lenkjeteksten.
- Handterer HTTP 429 og nettverksfeil med retry og eksponentiell backoff.
- Kan hente `Se skannet versjon` (`scanid`, `urlscan`) frå kvar bustadside med
  gjenopptaking (`scan_status`: `ok`, `ingen`, eller tom viss ikkje sjekka enno),
  slik at køyringa kan avbrytast og haldast fram utan å miste framdrift.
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

RURAL_URL = "https://www.digitalarkivet.no/census/related/rural-residences/{tkid}"
URBAN_URL = "https://www.digitalarkivet.no/census/related/urban-residences/{tkid}"
UA = "UrbGIS-DataExt/1.0"
BID_RE = re.compile(r"([bg]f\d+)")
SCAN_ID_RE = re.compile(r"https?://media\.digitalarkivet\.no/(f[a-z]\d+)")

FIELDNAMES = [
    "bid",
    "btype",
    "knr",
    "kid",
    "tkid",
    "url",
    "urltext",
    "ant",
    "bnr",
    "bnavn",
    "scanid",
    "urlscan",
    "scan_status",
]

_thread_local = threading.local()


def get_session() -> requests.Session:
    """Returnerer ein tråd-lokal requests.Session med User-Agent."""
    if not hasattr(_thread_local, "session"):
        s = requests.Session()
        s.headers.update({"User-Agent": UA})
        _thread_local.session = s
    return _thread_local.session


def fetch_with_retry(
    url: str,
    params: dict | None = None,
    retries: int = 6,
    pause: float = 0.0,
    allow_404: bool = False,
) -> requests.Response | None:
    """Hentar ein URL med retry og eksponentiell backoff ved nettverksfeil / HTTP 429."""
    session = get_session()
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            if pause > 0:
                time.sleep(pause)
            resp = session.get(url, params=params, timeout=20)
            if allow_404 and resp.status_code == 404:
                return None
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


def is_urban_knr(knr: str) -> bool:
    """I 1920-teljinga har bykommunar (kjøpstad/ladestad) normalt kommunenr xx01-xx09."""
    knr = (knr or "").strip()
    return len(knr) == 4 and knr[2:4].isdigit() and int(knr[2:4]) < 10


def fetch_units_from_endpoint(endpoint_tpl: str, row: dict, pause: float = 0.0) -> list[dict] | None:
    """Hentar alle bustader frå eit `related/*-residences`-endepunkt. Returnerer None ved 404."""
    tkid = row["tkid"]
    knr = row.get("knr", "")
    kid = row.get("kid", "")
    orig_url = row.get("url", "")

    units = []
    seen_bids = set()
    page = 1

    while True:
        resp = fetch_with_retry(endpoint_tpl.format(tkid=tkid), {"page": page}, pause=pause, allow_404=True)
        if resp is None:
            return None if page == 1 else units

        data = resp.json()
        view = data.get("view") or ""
        if view:
            soup = BeautifulSoup(view, "lxml")
            for a in soup.select("h4 a[href], a[href*='/census/rural-residence/'], a[href*='/census/urban-residence/']"):
                hr = a.get("href", "").strip()
                m = BID_RE.search(hr)
                if not m:
                    continue
                bid = m.group(1)
                if bid in seen_bids:
                    continue
                seen_bids.add(bid)

                num_span = a.select_one("span.de-emphasized")
                if num_span:
                    bnr = num_span.get_text(strip=True)
                    num_span.extract()
                    bnavn = re.sub(r"\s+", " ", a.get_text(" ", strip=True)).strip()
                else:
                    full_txt = re.sub(r"\s+", " ", a.get_text(" ", strip=True)).strip()
                    parts = full_txt.split(" ", 1)
                    bnr = parts[0] if len(parts) > 1 and parts[0].isdigit() else ""
                    bnavn = parts[1] if bnr and len(parts) > 1 else full_txt

                units.append(
                    {
                        "bid": bid,
                        "btype": bid[:2],
                        "knr": knr,
                        "kid": kid,
                        "tkid": tkid,
                        "url": hr,
                        "urltext": orig_url,
                        "ant": "0",
                        "bnr": bnr,
                        "bnavn": bnavn,
                        "scanid": "",
                        "urlscan": "",
                        "scan_status": "",
                    }
                )

        if not data.get("nextPage"):
            break
        page += 1

    return units


def fetch_units_for_tkid(row: dict, pause: float = 0.0) -> tuple[str, list[dict]]:
    """Hentar bustader for éin teljekrets, med fallback mellom urban og rural."""
    endpoints = [URBAN_URL, RURAL_URL] if is_urban_knr(row.get("knr", "")) else [RURAL_URL, URBAN_URL]
    for ep in endpoints:
        units = fetch_units_from_endpoint(ep, row, pause=pause)
        if units:
            return row["tkid"], units
    return row["tkid"], []


def fetch_scan_link(unit_url: str, pause: float = 0.0) -> tuple[str, str, str]:
    """Hentar `Se skannet versjon` frå bustadsida. Returnerer (scanid, urlscan, status)."""
    resp = fetch_with_retry(unit_url, pause=pause)
    soup = BeautifulSoup(resp.text, "lxml")
    for a in soup.select('a[href*="media.digitalarkivet.no/"]'):
        href = a.get("href", "").strip()
        m = SCAN_ID_RE.match(href)
        if m:
            return m.group(1), href, "ok"
    return "", "", "ingen"


def write_b2d_atomic(output_file: Path, rows: list[dict]) -> None:
    """Skriv `b2d.csv` atomisk via `.tmp`-fil."""
    tmp_file = output_file.with_suffix(output_file.suffix + ".tmp")
    with open(tmp_file, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES, delimiter="\t", lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    tmp_file.replace(output_file)


def process_bosteder(
    aar: str,
    datadir: str,
    versjon: str,
    infil_name: str,
    utfil_name: str,
    workers: int = 4,
    pause: float = 0.0,
    skip_scan: bool = False,
    kun_scan: bool = False,
    save_every: int = 2000,
) -> int:
    base_dir = Path(datadir) / aar
    if versjon:
        base_dir = base_dir / versjon
    input_file = base_dir / infil_name
    output_file = base_dir / utfil_name

    if not kun_scan and not input_file.exists():
        print(f"FEIL: Fann ikkje inndatafil {input_file}", file=sys.stderr)
        return 1

    base_dir.mkdir(parents=True, exist_ok=True)

    existing_scan_by_bid: dict[str, tuple[str, str, str]] = {}
    existing_rows: list[dict] = []
    if output_file.exists():
        with open(output_file, "r", encoding="utf-8", newline="") as f:
            existing_rows = list(csv.DictReader(f, delimiter="\t"))
        for r in existing_rows:
            if r.get("scan_status") in ("ok", "ingen"):
                existing_scan_by_bid[r["bid"]] = (
                    r.get("scanid", ""),
                    r.get("urlscan", ""),
                    r.get("scan_status", ""),
                )

    if kun_scan:
        if not existing_rows:
            print(f"FEIL: --kun-scan krev at {output_file} finst frå før.", file=sys.stderr)
            return 1
        ordered_rows = existing_rows
        print(f"Gjenopptek henting av biletelenkjer i {output_file} ({len(ordered_rows)} bustader)...")
    else:
        with open(input_file, "r", encoding="utf-8", newline="") as f:
            tkid_rows = list(csv.DictReader(f, delimiter="\t"))

        print(f"Startar henting av bustader for år {aar} ({base_dir})")
        print(f"Teljekretsar i {infil_name}: {len(tkid_rows)}")

        results_by_tkid: dict[str, list[dict]] = {}
        errors: list[tuple[str, str]] = []
        empty_tkids: list[str] = []

        with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            fut_to_tkid = {pool.submit(fetch_units_for_tkid, r, pause): r["tkid"] for r in tkid_rows}
            done_count = 0
            for fut in as_completed(fut_to_tkid):
                tkid = fut_to_tkid[fut]
                done_count += 1
                try:
                    _, units = fut.result()
                    results_by_tkid[tkid] = units
                    if not units:
                        empty_tkids.append(tkid)
                except Exception as exc:
                    errors.append((tkid, str(exc)))
                if done_count % 250 == 0 or done_count == len(tkid_rows):
                    total_so_far = sum(len(v) for v in results_by_tkid.values())
                    print(f"  Teljekretsar: {done_count}/{len(tkid_rows)} ({total_so_far} bustader)...")

        if errors:
            print(f"FEIL: {len(errors)} teljekretsar feila:", file=sys.stderr)
            for tkid, msg in errors[:10]:
                print(f"  tkid {tkid}: {msg}", file=sys.stderr)
            return 1

        ordered_rows = []
        seen_bids = set()
        for r in tkid_rows:
            for u in results_by_tkid.get(r["tkid"], []):
                if u["bid"] in seen_bids:
                    continue
                seen_bids.add(u["bid"])
                if u["bid"] in existing_scan_by_bid:
                    u["scanid"], u["urlscan"], u["scan_status"] = existing_scan_by_bid[u["bid"]]
                ordered_rows.append(u)

        write_b2d_atomic(output_file, ordered_rows)
        n_bf = sum(1 for u in ordered_rows if u["btype"] == "bf")
        n_gf = sum(1 for u in ordered_rows if u["btype"] == "gf")
        print(f"Lagra {len(ordered_rows)} bustader ({n_bf} bf, {n_gf} gf) i {output_file}")
        if empty_tkids:
            print(f"ÅTVARING: {len(empty_tkids)} teljekretsar gav 0 bustader: {empty_tkids[:10]}", file=sys.stderr)

    if not skip_scan:
        pending_indices = [
            idx for idx, r in enumerate(ordered_rows) if r.get("scan_status") not in ("ok", "ingen")
        ]
        print(f"Hentar biletelenkje for {len(pending_indices)} gjenståande bustader (av {len(ordered_rows)})...")
        scan_errors = 0
        done_since_save = 0

        if pending_indices:
            with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
                fut_to_idx = {
                    pool.submit(fetch_scan_link, ordered_rows[idx]["url"], pause): idx
                    for idx in pending_indices
                }
                done_scans = 0
                for fut in as_completed(fut_to_idx):
                    idx = fut_to_idx[fut]
                    done_scans += 1
                    done_since_save += 1
                    try:
                        scanid, urlscan, status = fut.result()
                        ordered_rows[idx]["scanid"] = scanid
                        ordered_rows[idx]["urlscan"] = urlscan
                        ordered_rows[idx]["scan_status"] = status
                    except Exception as exc:
                        scan_errors += 1
                        if scan_errors <= 10:
                            print(f"  Feil for {ordered_rows[idx]['bid']}: {exc}", file=sys.stderr)

                    if done_since_save >= save_every:
                        write_b2d_atomic(output_file, ordered_rows)
                        done_since_save = 0
                    if done_scans % 1000 == 0 or done_scans == len(pending_indices):
                        print(f"  Biletelenkjer: {done_scans}/{len(pending_indices)} (feil: {scan_errors})...")

            write_b2d_atomic(output_file, ordered_rows)
            if scan_errors:
                print(
                    f"ÅTVARING: {scan_errors} bustader feila. Køyr med --kun-scan for å ta att resten.",
                    file=sys.stderr,
                )
                return 1

    with_scan = sum(1 for r in ordered_rows if r.get("scanid"))
    print("-" * 40)
    print(f"Ferdig! Totalt {len(ordered_rows)} bustader i {output_file}")
    print(f"  Bustader med kopla bilete-ID (scanid): {with_scan}/{len(ordered_rows)}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Hentar bustader (bfid/gfid) og koplar til bilete-ID.")
    parser.add_argument("--aar", type=str, default="1920", help="Folketeljingsår (t.d. 1920)")
    parser.add_argument("--datadir", type=str, default="/home/arne/censhwr/dadata", help="Hovudmappe for data")
    parser.add_argument("--versjon", type=str, default="v03", help="Versjonsmappe under årskatalog (t.d. v03)")
    parser.add_argument("--infil", type=str, default="tkid.csv", help="Namn på inputfil (default: tkid.csv)")
    parser.add_argument("--utfil", type=str, default="b2d.csv", help="Namn på outputfil (default: b2d.csv)")
    parser.add_argument("--workers", type=int, default=4, help="Tal på parallelle trådar (default: 4)")
    parser.add_argument("--pause", type=float, default=0.1, help="Pause i sekund før kvart kall (default: 0.1)")
    parser.add_argument("--skip-scan", action="store_true", help="Hopp over henting av biletelenkje per bustad")
    parser.add_argument("--kun-scan", action="store_true", help="Hent berre manglande biletelenkjer for eksisterande b2d.csv")

    args = parser.parse_args()
    return process_bosteder(
        aar=args.aar,
        datadir=args.datadir,
        versjon=args.versjon,
        infil_name=args.infil,
        utfil_name=args.utfil,
        workers=args.workers,
        pause=args.pause,
        skip_scan=args.skip_scan,
        kun_scan=args.kun_scan,
    )


if __name__ == "__main__":
    sys.exit(main())
