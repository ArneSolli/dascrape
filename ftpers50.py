#!/usr/bin/env python3
# -*- coding: utf-8 -*-
r"""Hentar alle personane på kvar bustad/leilegheit i ei folketeljing frå Digitalarkivet.

Tilpassa `v03` og høgare:
- `--type by` les `lid.csv` (`overid` = `lid`).
- `--type land` les `b2d.csv` filtrert på `bf`-postar (`overid` = `bid`).
- Treng ikkje `hidl.csv` eller `hidb_fixed.csv`: hentar første `pf`-id frå
  `census/related/persons/<overid>?page=1` og deretter `/api/person/<pf>/json`.
  Ved 50 eller fleire personar blir resten henta frå side 2, 3 … til `nextPage` er false.
- Fører med `koder` (`knr`), `scanid` og `urlscan` frå inndatafila inn på kvar person.
- Brukar `requests.Session` med retry og eksponentiell backoff ved HTTP 429 / nettverksfeil,
  og standard `--pause 0.1` sekund mellom kall.
- Skriv alle personane på ein bustad samla med `flush()`, slik at avbroten køyring kan
  gjenopptakast utan halve bustader.
- `--reparer` sjekkar eksisterande JSONL-fil og hentar resten for bustader med nøyaktig 50 personar.
"""
import argparse
import csv
import json
import re
import sys
import time
from collections import defaultdict
from pathlib import Path

import requests

API_URL = "https://www.digitalarkivet.no/api/person/{}/json"
RELATERTE_URL = "https://www.digitalarkivet.no/census/related/persons/{}?page={}"
GRENSE = 50
MAKS_SIDER = 200
UA = "UrbGIS-DataExt/1.0"
PID_RE = re.compile(r"census/person/(pf\d+)")


def make_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": UA})
    return s


def hent_json(session: requests.Session, url: str, retries: int = 6, pause: float = 0.1, timeout: int = 20) -> dict:
    """Hentar JSON frå Digitalarkivet med retry og eksponentiell backoff ved HTTP 429."""
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            if pause > 0:
                time.sleep(pause)
            resp = session.get(url, timeout=timeout)
            if resp.status_code in (429, 502, 503, 504):
                retry_after = resp.headers.get("Retry-After")
                wait_s = float(retry_after) if retry_after and retry_after.isdigit() else min(30.0, 2.0 ** attempt)
                last_err = requests.HTTPError(f"{resp.status_code} for {url}", response=resp)
                if attempt < retries:
                    time.sleep(wait_s)
                    continue
            resp.raise_for_status()
            data = resp.json()
            # Digitalarkivet returnerer av og til dobbelt-koda JSON (ein JSON-streng inni JSON)
            if isinstance(data, str):
                data = json.loads(data)
            return data
        except (requests.RequestException, ValueError) as err:
            last_err = err
            if attempt < retries:
                time.sleep(min(20.0, 1.5 * attempt))
    raise RuntimeError(f"Klarte ikkje å hente {url}: {last_err}")


def hent_resten(
    session: requests.Session,
    overid: str,
    kjende: set[str],
    start_side: int = 2,
    pause: float = 0.1,
) -> list[dict]:
    """Hentar personane etter dei 50 første på bustaden `overid` frå «Vis flere»."""
    nye = []
    for side in range(start_side, MAKS_SIDER + 2):
        svar = hent_json(session, RELATERTE_URL.format(overid, side), pause=pause)
        idar = list(dict.fromkeys(PID_RE.findall(svar.get("view") or "")))
        for pid in idar:
            if pid in kjende:
                continue
            p = hent_json(session, API_URL.format(pid), pause=pause).get("individual")
            if not p or p.get("id") != pid:
                raise RuntimeError(f"API-et gav ikkje {pid} i «individual»")
            nye.append(p)
            kjende.add(pid)
        if not svar.get("nextPage") or not idar:
            return nye
    raise RuntimeError(f"Meir enn {MAKS_SIDER} sider i «Vis flere» for {overid}")


def bustad_personar(session: requests.Session, overid: str, pid: str = "", pause: float = 0.1) -> list[dict]:
    """Hentar alle personane på bustaden/leilegheita `overid`."""
    side1 = None
    if not pid:
        side1 = hent_json(session, RELATERTE_URL.format(overid, 1), pause=pause)
        idar1 = list(dict.fromkeys(PID_RE.findall(side1.get("view") or "")))
        if not idar1:
            return []
        pid = idar1[0]

    data = hent_json(session, API_URL.format(pid), pause=pause)
    individuals = data.get("individuals") or []
    personar = list(individuals)
    kjende = {p.get("id") for p in personar if p.get("id")}
    eigen = data.get("individual")
    if eigen and eigen.get("id") and eigen.get("id") not in kjende:
        personar.append(eigen)
        kjende.add(eigen.get("id"))

    if len(individuals) >= GRENSE or (side1 and side1.get("nextPage")):
        faktisk_overid = (eigen or (individuals[0] if individuals else {})).get("overid") or overid
        personar += hent_resten(session, faktisk_overid, kjende, start_side=2, pause=pause)

    return personar


def get_processed_bids(jsonl_path: Path) -> set[str]:
    """Kva bustader (`overid`) som alt er henta, etter JSONL-fila."""
    processed = set()
    if jsonl_path.exists():
        with open(jsonl_path, "r", encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                try:
                    bid = json.loads(line).get("overid")
                except json.JSONDecodeError:
                    continue
                if bid:
                    processed.add(str(bid))
        print(f"Fann {len(processed)} bustader (overid) som alt er henta.")
    return processed


def stiar(year: str, datadir: str, versjon: str, ptype: str) -> tuple[Path, Path, str]:
    base_dir = Path(datadir) / year
    if versjon:
        base_dir = base_dir / versjon
    if ptype == "by":
        return base_dir / "lid.csv", base_dir / "personby.jsonl", "lid"
    return base_dir / "b2d.csv", base_dir / "personland.jsonl", "bid"


def process_person_api(year: str, datadir: str, versjon: str, ptype: str, pause: float = 0.1) -> int:
    input_file, output_jsonl, overid_col = stiar(year, datadir, versjon, ptype)
    if not input_file.exists():
        print(f"FEIL: Fann ikkje inndatafil {input_file}", file=sys.stderr)
        return 1

    output_jsonl.parent.mkdir(parents=True, exist_ok=True)
    print(f"Filer: {input_file} -> {output_jsonl} (type={ptype})")

    processed_bids = get_processed_bids(output_jsonl)
    session = make_session()
    in_count = out_count = skip_count = empty_count = lange = feil = 0

    with open(input_file, "r", encoding="utf-8-sig", newline="") as fin, \
         open(output_jsonl, "a", encoding="utf-8") as f_jsonl:
        reader = csv.DictReader(fin, delimiter="\t")
        for row in reader:
            if overid_col not in row:
                print(f"FEIL: Fann ikkje kolonna {overid_col!r}. Kolonner: {list(row.keys())}", file=sys.stderr)
                return 1

            bid = str(row[overid_col]).strip()
            if ptype == "land" and not bid.startswith("bf"):
                continue

            in_count += 1
            if bid in processed_bids:
                skip_count += 1
                continue

            pid = str(row.get("pid", "")).strip()
            try:
                personar = bustad_personar(session, bid, pid=pid, pause=pause)
            except Exception as e:
                feil += 1
                print(f"\nFeil ved henting av {overid_col} {bid}: {e}", file=sys.stderr)
                continue

            if not personar:
                empty_count += 1
            else:
                scanid = row.get("scanid", "")
                urlscan = row.get("urlscan", "")
                knr = row.get("knr", "")
                for person in personar:
                    person["koder"] = knr
                    if scanid:
                        person["scanid"] = scanid
                    if urlscan:
                        person["urlscan"] = urlscan
                    f_jsonl.write(json.dumps(person, ensure_ascii=False) + "\n")
                f_jsonl.flush()
                out_count += len(personar)
                if len(personar) > GRENSE:
                    lange += 1

            processed_bids.add(bid)
            processed_bids.update(str(p["overid"]) for p in personar if p.get("overid"))

            if in_count % 500 == 0:
                print(
                    f"Status: {in_count} rader sjekka | Nye personar: {out_count} | "
                    f"Hoppa over: {skip_count} | Tome: {empty_count} | Feil: {feil}"
                )

    print("\n--- Ferdig ---")
    print(f"Inndata rader prosessert: {in_count}")
    print(f"Bustader hoppa over (allereie i JSONL): {skip_count}")
    print(f"Tome bustader/leilegheiter: {empty_count}")
    print(f"Nye person-oppføringar lagra: {out_count}")
    print(f"Bustader med meir enn {GRENSE} personar: {lange}")
    if feil:
        print(f"Bustader med feil (ikkje skrivne, blir henta ved neste køyring): {feil}", file=sys.stderr)
        return 1
    return 0


def reparer(year: str, datadir: str, versjon: str, ptype: str, pause: float = 0.1) -> int:
    """Hentar resten for bustader med nøyaktig 50 personar i JSONL-fila."""
    _, output_jsonl, _ = stiar(year, datadir, versjon, ptype)
    if not output_jsonl.exists():
        print(f"FEIL: Fann ikkje {output_jsonl}", file=sys.stderr)
        return 1

    per_bustad = defaultdict(set)
    meta = {}
    with open(output_jsonl, "r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            try:
                d = json.loads(line)
            except json.JSONDecodeError:
                continue
            o = d.get("overid")
            if o:
                per_bustad[o].add(d.get("id"))
                if o not in meta:
                    meta[o] = {
                        "koder": d.get("koder"),
                        "scanid": d.get("scanid", ""),
                        "urlscan": d.get("urlscan", ""),
                    }

    kandidatar = sorted(o for o, s in per_bustad.items() if len(s) == GRENSE)
    print(f"{output_jsonl}: {len(per_bustad)} bustader, {len(kandidatar)} med nøyaktig {GRENSE} personar.")

    session = make_session()
    nye_tot = utvida = feil = 0
    with open(output_jsonl, "a", encoding="utf-8") as f_jsonl:
        for i, o in enumerate(kandidatar, 1):
            try:
                nye = hent_resten(session, o, set(per_bustad[o]), pause=pause)
            except Exception as e:
                feil += 1
                print(f"\nFeil for bustad {o}: {e}", file=sys.stderr)
                continue
            m = meta[o]
            for p in nye:
                p["koder"] = m["koder"]
                if m["scanid"]:
                    p["scanid"] = m["scanid"]
                if m["urlscan"]:
                    p["urlscan"] = m["urlscan"]
                f_jsonl.write(json.dumps(p, ensure_ascii=False) + "\n")
            f_jsonl.flush()
            if nye:
                utvida += 1
                nye_tot += len(nye)
                print(f"{o}: {len(nye)} nye personar")
            if i % 100 == 0:
                print(f"Status: {i} av {len(kandidatar)} bustader sjekka | Nye personar: {nye_tot}")

    print("\n--- Ferdig ---")
    print(f"Bustader sjekka: {len(kandidatar)} | utvida: {utvida} | nye personar: {nye_tot}")
    if feil:
        print(f"Bustader med feil (køyr --reparer på nytt): {feil}", file=sys.stderr)
        return 1
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Hentar alle personar på kvar bustad/leilegheit frå Digitalarkivet (v03+)."
    )
    parser.add_argument("--aar", type=str, default="1920", help="Folketeljingsår (t.d. 1920)")
    parser.add_argument("--datadir", type=str, default="/home/arne/censhwr/dadata", help="Hovudmappe for data")
    parser.add_argument("--versjon", type=str, default="v03", help="Versjonsmappe under årskatalog (t.d. v03)")
    parser.add_argument("--type", type=str, choices=["by", "land"], default="land", help="Type (by eller land)")
    parser.add_argument(
        "--reparer",
        action="store_true",
        help="Hent resten for bustader med nøyaktig 50 personar i JSONL-fila som finst",
    )
    parser.add_argument("--pause", type=float, default=0.1, help="Pause i sekund før kvart kall (default: 0.1)")
    args = parser.parse_args()

    if args.reparer:
        return reparer(args.aar, args.datadir, args.versjon, args.type, pause=args.pause)
    return process_person_api(args.aar, args.datadir, args.versjon, args.type, pause=args.pause)


if __name__ == "__main__":
    sys.exit(main())
