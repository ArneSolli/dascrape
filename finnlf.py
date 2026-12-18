#!/usr/bin/env python3
# -*- coding: utf-8 -*-
r"""Hentar leilegheiter (`lfid`) for by-bustader (`gfid`) frå `b2d.csv`.

Funksjonalitet:
- Filtrerer `b2d.csv` på `gf`-postar (by-bustader).
- Hentar leilegheiter frå `census/related/apartments/{gfid}?page={n}`.
- Dersom ein `gfid` har 0 leilegheiter, sjekkar `census/related/persons/{gfid}` for
  eventuelle personar (`pf...`) og skriv dei til `hidg.csv`.
- Tek med `scanid` og `urlscan` frå `b2d.csv` inn i `lid.csv` og `hidg.csv`.
- Handterer HTTP 429 og nettverksfeil med retry og eksponentiell backoff, og støttar
  standard 0,1 s pause mellom kall.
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

APARTMENTS_URL = "https://www.digitalarkivet.no/census/related/apartments/{bid}"
PERSONS_URL = "https://www.digitalarkivet.no/census/related/persons/{bid}"
UA = "UrbGIS-DataExt/1.0"
LID_RE = re.compile(r"(lf\d+)")
PID_RE = re.compile(r"(pf\d+)")

LID_FIELDS = ["lid", "knr", "bid", "url", "urltext", "tkid", "lnr", "scanid", "urlscan"]
HIDG_FIELDS = ["pid", "knr", "bid", "url", "urltext", "tkid", "scanid", "urlscan"]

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
    pause: float = 0.1,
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


def fetch_apartments_for_gf(row: dict, pause: float = 0.1) -> tuple[str, list[dict], list[dict]]:
    """Hentar leilegheiter (og evt. direkte personar viss 0 leilegheiter) for éin `gfid`."""
    bid = row["bid"]
    knr = row.get("knr", "")
    tkid = row.get("tkid", "")
    gf_url = row.get("url", "")
    scanid = row.get("scanid", "")
    urlscan = row.get("urlscan", "")

    lids = []
    seen_lids = set()
    page = 1

    while True:
        resp = fetch_with_retry(APARTMENTS_URL.format(bid=bid), {"page": page}, pause=pause, allow_404=True)
        if resp is None:
            break
        data = resp.json()
        view = data.get("view") or ""
        if view:
            soup = BeautifulSoup(view, "lxml")
            for a in soup.select("h4 a[href], a[href*='/census/apartment/']"):
                hr = a.get("href", "").strip()
                m = LID_RE.search(hr)
                if not m:
                    continue
                lid = m.group(1)
                if lid in seen_lids:
                    continue
                seen_lids.add(lid)
                lnr = re.sub(r"\s+", " ", a.get_text(" ", strip=True)).strip()
                lids.append(
                    {
                        "lid": lid,
                        "knr": knr,
                        "bid": bid,
                        "url": hr,
                        "urltext": gf_url,
                        "tkid": tkid,
                        "lnr": lnr,
                        "scanid": scanid,
                        "urlscan": urlscan,
                    }
                )
        if not data.get("nextPage"):
            break
        page += 1

    hidg = []
    if not lids:
        seen_pids = set()
        page = 1
        while True:
            resp = fetch_with_retry(PERSONS_URL.format(bid=bid), {"page": page}, pause=pause, allow_404=True)
            if resp is None:
                break
            data = resp.json()
            view = data.get("view") or ""
            if view:
                soup = BeautifulSoup(view, "lxml")
                for a in soup.select("a[href*='/census/person/']"):
                    hr = a.get("href", "").strip()
                    m = PID_RE.search(hr)
                    if not m:
                        continue
                    pid = m.group(1)
                    if pid in seen_pids:
                        continue
                    seen_pids.add(pid)
                    hidg.append(
                        {
                            "pid": pid,
                            "knr": knr,
                            "bid": bid,
                            "url": hr,
                            "urltext": gf_url,
                            "tkid": tkid,
                            "scanid": scanid,
                            "urlscan": urlscan,
                        }
                    )
                    break  # berre første hovudperson per bustad, som i tidlegare oppsett
            if hidg or not data.get("nextPage"):
                break
            page += 1

    return bid, lids, hidg


def write_tsv_atomic(path: Path, fieldnames: list[str], rows: list[dict]) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, delimiter="\t", lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    tmp.replace(path)


def process_apartments(
    aar: str,
    datadir: str,
    versjon: str,
    infil_name: str,
    utfil_lid: str,
    utfil_hidg: str,
    workers: int = 4,
    pause: float = 0.1,
) -> int:
    base_dir = Path(datadir) / aar
    if versjon:
        base_dir = base_dir / versjon
    input_file = base_dir / infil_name
    lid_file = base_dir / utfil_lid
    hidg_file = base_dir / utfil_hidg

    if not input_file.exists():
        print(f"FEIL: Fann ikkje inndatafil {input_file}", file=sys.stderr)
        return 1

    with open(input_file, "r", encoding="utf-8", newline="") as f:
        gf_rows = [r for r in csv.DictReader(f, delimiter="\t") if r.get("bid", "").startswith("gf")]

    print(f"Startar henting av leilegheiter for år {aar} ({base_dir})")
    print(f"By-bustader (gf) i {infil_name}: {len(gf_rows)}")

    lids_by_bid: dict[str, list[dict]] = {}
    hidg_by_bid: dict[str, list[dict]] = {}
    errors: list[tuple[str, str]] = []
    empty_gfs: list[str] = []

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        fut_to_bid = {pool.submit(fetch_apartments_for_gf, r, pause): r["bid"] for r in gf_rows}
        done_count = 0
        for fut in as_completed(fut_to_bid):
            bid = fut_to_bid[fut]
            done_count += 1
            try:
                _, lids, hidg = fut.result()
                lids_by_bid[bid] = lids
                hidg_by_bid[bid] = hidg
                if not lids and not hidg:
                    empty_gfs.append(bid)
            except Exception as exc:
                errors.append((bid, str(exc)))
            if done_count % 1000 == 0 or done_count == len(gf_rows):
                total_lids = sum(len(v) for v in lids_by_bid.values())
                total_hidg = sum(len(v) for v in hidg_by_bid.values())
                print(f"  Prosessert {done_count}/{len(gf_rows)} gf ({total_lids} leilegheiter, {total_hidg} hidg)...")

    if errors:
        print(f"FEIL: {len(errors)} gf-postar feila:", file=sys.stderr)
        for bid, msg in errors[:10]:
            print(f"  {bid}: {msg}", file=sys.stderr)
        return 1

    ordered_lids = []
    ordered_hidg = []
    seen_lids = set()
    for r in gf_rows:
        bid = r["bid"]
        for l in lids_by_bid.get(bid, []):
            if l["lid"] not in seen_lids:
                seen_lids.add(l["lid"])
                ordered_lids.append(l)
        ordered_hidg.extend(hidg_by_bid.get(bid, []))

    write_tsv_atomic(lid_file, LID_FIELDS, ordered_lids)
    write_tsv_atomic(hidg_file, HIDG_FIELDS, ordered_hidg)

    print("-" * 40)
    print(f"Ferdig! Lagra {len(ordered_lids)} leilegheiter i {lid_file}")
    print(f"        Lagra {len(ordered_hidg)} direkte personar i {hidg_file}")
    if empty_gfs:
        print(f"Merk: {len(empty_gfs)} gf-postar hadde verken leilegheit eller direkte person (t.d. {empty_gfs[:5]})")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Hentar leilegheiter (lfid) for by-bustader (gfid).")
    parser.add_argument("--aar", type=str, default="1920", help="Folketeljingsår (t.d. 1920)")
    parser.add_argument("--datadir", type=str, default="/home/arne/censhwr/dadata", help="Hovudmappe for data")
    parser.add_argument("--versjon", type=str, default="v03", help="Versjonsmappe under årskatalog (t.d. v03)")
    parser.add_argument("--infil", type=str, default="b2d.csv", help="Namn på inputfil (default: b2d.csv)")
    parser.add_argument("--utfil-lid", type=str, default="lid.csv", help="Namn på utfil for leilegheiter (default: lid.csv)")
    parser.add_argument("--utfil-hidg", type=str, default="hidg.csv", help="Namn på utfil for direkte personar (default: hidg.csv)")
    parser.add_argument("--workers", type=int, default=4, help="Tal på parallelle trådar (default: 4)")
    parser.add_argument("--pause", type=float, default=0.1, help="Pause i sekund før kvart kall (default: 0.1)")

    args = parser.parse_args()
    return process_apartments(
        aar=args.aar,
        datadir=args.datadir,
        versjon=args.versjon,
        infil_name=args.infil,
        utfil_lid=args.utfil_lid,
        utfil_hidg=args.utfil_hidg,
        workers=args.workers,
        pause=args.pause,
    )


if __name__ == "__main__":
    sys.exit(main())
