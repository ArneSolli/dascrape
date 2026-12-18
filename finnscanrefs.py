#!/usr/bin/env python3
# -*- coding: utf-8 -*-
r"""Hentar innhaldstabellen (`scanrefs.csv`) frå `media.digitalarkivet.no/ft/contents/<kid>`.

Trekkjer ut kvar rad i innhaldstabellen (`Listetype`, `Beskrivelse`, `Startside`, `startlink`,
`sluttside`) og legg til ein standardisert `kategori`-kolonne via `kategoriser_listetype()`.

Støttar versjonert katalog via `--versjon` (standard `v03`) og standard `--pause 0.1`.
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

FIELDNAMES = [
    "knr",
    "kildeid",
    "Listetype",
    "kategori",
    "Beskrivelse",
    "Startside",
    "startlink",
    "sluttside",
]

# Rekkjefølgja på reglane er viktig: meir spesifikke mønster kjem før generelle.
# Kategorinamn er utan mellomrom, bindestrek og parentes slik at dei kan brukast direkte som mappenamn.
KATEGORI_REGLAR: list[tuple[str, tuple[str, ...]]] = [
    ("kart", ("kart",)),
    ("skipslister", ("skipslist",)),
    ("hoved_og_kretslister", ("hoved- og kretslist",)),
    ("hovedliste", ("hovedlist", "hovudlist")),
    ("rekonstruerte_kretslister", ("rekonstruerte kretslist",)),
    ("kretslister", ("kretslist", "krinslist")),
    ("hus_og_husholdningslister", ("hus- og husholdningslist", "huslister og husholdningslist")),
    ("husholdningslister", ("husholdningslist",)),
    ("huslister", ("huslist",)),
    ("personsedler", ("personsed", "seddelskrivning")),
    ("sammendrag", ("sammendrag", "samandrag", "statistikk", "folketall på øyer")),
    ("korrespondanse", ("korrespondanse", "korespondanse", "brev ")),
    ("notat", ("notat", "anmerkning", "merknad")),
    (
        "matrikkel_og_eiendom",
        ("matrikkel", "matrikulerte", "eiendom", "bruksnummer", "sommerbolig", "tettbebyggelse"),
    ),
    (
        "personer_spesielle",
        ("ufullstendige opplysninger", "fraværende og midlertidig"),
    ),
    (
        "administrasjon",
        (
            "ordningen av folketellingen",
            "oversikt over sokn",
            "om herredet",
            "menigheter og kretser",
            "vannskadde lister",
            "inndeling i tellingskretser",
            "folketellingsstyret",
            "opprettelse av",
            "vedlegg",
        ),
    ),
]


def kategoriser_listetype(listetype: str) -> str:
    """Standardiserer fritekst `Listetype` frå Digitalarkivet til mappenamn-sikre kategoriar."""
    s = re.sub(r"\s+", " ", (listetype or "").strip()).lower()
    if not s:
        return "annet"
    for kategori, patterns in KATEGORI_REGLAR:
        if any(p in s for p in patterns):
            return kategori
    return "annet"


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


def fetch_contents_for_kid(row: dict, pause: float = 0.1) -> list[dict]:
    """Hentar alle innhaldsrader for éi kjelde-ID."""
    kid = row["kid"]
    knr = row.get("knr", "")

    resp = fetch_with_retry(CONTENTS_URL.format(kid=kid), pause=pause)
    if "/ft/contents/" not in resp.url:
        return []

    soup = BeautifulSoup(resp.text, "lxml")
    raw_rows = []
    for tr in soup.select("tr"):
        tds = tr.find_all("td")
        if len(tds) < 2:
            continue
        a = tr.select_one('a[href*="/view/"]')
        if not a:
            continue
        listetype = re.sub(r"\s+", " ", tds[0].get_text(" ", strip=True)).strip()
        beskrivelse = re.sub(r"\s+", " ", tds[1].get_text(" ", strip=True)).strip()
        startside = a.get_text(" ", strip=True)
        startlink = a.get("href", "").strip()
        raw_rows.append(
            {
                "knr": knr,
                "kildeid": kid,
                "Listetype": listetype,
                "kategori": kategoriser_listetype(listetype),
                "Beskrivelse": beskrivelse,
                "Startside": startside,
                "startlink": startlink,
                "sluttside": "",
            }
        )

    for i in range(len(raw_rows) - 1):
        raw_rows[i]["sluttside"] = raw_rows[i + 1]["Startside"]

    return raw_rows


def is_transcribed(row: dict) -> bool:
    if "urltrans" in row:
        return bool(row["urltrans"].strip())
    return row.get("format", "").strip() != "scan"


def process_scanrefs(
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
    output_file = base_dir / utfil_name

    if not input_file.exists():
        print(f"FEIL: Fann ikkje inndatafil {input_file}", file=sys.stderr)
        return 1

    with open(input_file, "r", encoding="utf-8", newline="") as f:
        all_rows = list(csv.DictReader(f, delimiter="\t"))

    sources = all_rows if alle else [r for r in all_rows if is_transcribed(r)]
    print(f"Startar henting av scanrefs for år {aar} ({base_dir})")
    print(f"Kjelder som blir sjekka: {len(sources)} (av {len(all_rows)} i {infil_name})")

    results_by_kid: dict[str, list[dict]] = {}
    errors: list[tuple[str, str]] = []

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        fut_to_kid = {pool.submit(fetch_contents_for_kid, r, pause): r["kid"] for r in sources}
        done_count = 0
        for fut in as_completed(fut_to_kid):
            kid = fut_to_kid[fut]
            done_count += 1
            try:
                results_by_kid[kid] = fut.result()
            except Exception as exc:
                errors.append((kid, str(exc)))
            if done_count % 100 == 0 or done_count == len(sources):
                total_rows = sum(len(v) for v in results_by_kid.values())
                print(f"  Prosessert {done_count}/{len(sources)} kjelder ({total_rows} rader)...")

    if errors:
        print(f"FEIL: {len(errors)} kjelder feila:", file=sys.stderr)
        for kid, msg in errors[:10]:
            print(f"  kid {kid}: {msg}", file=sys.stderr)
        return 1

    ordered = []
    for r in sources:
        ordered.extend(results_by_kid.get(r["kid"], []))

    tmp_file = output_file.with_suffix(output_file.suffix + ".tmp")
    with open(tmp_file, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES, delimiter="\t", lineterminator="\n")
        writer.writeheader()
        writer.writerows(ordered)
    tmp_file.replace(output_file)

    print("-" * 40)
    print(f"Ferdig! Lagra {len(ordered)} rader i {output_file}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Hentar scanrefs.csv med kategorisering frå Digitalarkivet.")
    parser.add_argument("--aar", type=str, default="1920", help="Folketeljingsår (t.d. 1920)")
    parser.add_argument("--datadir", type=str, default="/home/arne/censhwr/dadata", help="Hovudmappe for data")
    parser.add_argument("--versjon", type=str, default="v03", help="Versjonsmappe under årskatalog (t.d. v03)")
    parser.add_argument("--infil", type=str, default="kidtab.csv", help="Namn på inputfil (default: kidtab.csv)")
    parser.add_argument("--utfil", type=str, default="scanrefs.csv", help="Namn på outputfil (default: scanrefs.csv)")
    parser.add_argument("--alle", action="store_true", help="Ta med kjelder som berre er skanna òg")
    parser.add_argument("--workers", type=int, default=4, help="Tal på parallelle trådar (default: 4)")
    parser.add_argument("--pause", type=float, default=0.1, help="Pause i sekund før kvart kall (default: 0.1)")

    args = parser.parse_args()
    return process_scanrefs(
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
