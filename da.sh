#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
AAR="${1:-1920}"
VERSJON="${2:-v03}"
DATADIR="${DATADIR:-/home/arne/censhwr/dadata}"
PAUSE="${PAUSE:-0.1}"
WORKERS="${WORKERS:-4}"
OUT_DIR="${DATADIR}/${AAR}/${VERSJON}"

echo "Digitalarkivet-pipeline (år=${AAR}, versjon=${VERSJON}, utdata=${OUT_DIR})"
echo "Trykk ein tast for å starte (Ctrl+C for å avbryte)..."
read -n 1 -s
echo ""

run_pipeline() {
    echo "=== 1. Hente kjelde-ID (finnkid.py) ==="
    python3 "${SCRIPT_DIR}/finnkid.py" --datadir "${DATADIR}" --aar "${AAR}" --versjon "${VERSJON}" --pause "${PAUSE}"
    wc -l "${OUT_DIR}/kidtab.csv"

    echo "=== 1b. Hente Hovedliste-ftid per kommune (finnkomm.py) ==="
    python3 "${SCRIPT_DIR}/finnkomm.py" --datadir "${DATADIR}" --aar "${AAR}" --versjon "${VERSJON}" --workers "${WORKERS}" --pause "${PAUSE}"
    wc -l "${OUT_DIR}/komm${AAR}.csv"

    echo "=== 1c. Hente innhaldstabell og kategorisere listetypar (finnscanrefs.py) ==="
    python3 "${SCRIPT_DIR}/finnscanrefs.py" --datadir "${DATADIR}" --aar "${AAR}" --versjon "${VERSJON}" --workers "${WORKERS}" --pause "${PAUSE}"
    wc -l "${OUT_DIR}/scanrefs.csv"

    echo "=== 2. Hente teljekretsar og skanna lenkjer (finntk.py) ==="
    python3 "${SCRIPT_DIR}/finntk.py" --datadir "${DATADIR}" --aar "${AAR}" --versjon "${VERSJON}" --workers "${WORKERS}" --pause "${PAUSE}"
    wc -l "${OUT_DIR}/tkid.csv"

    echo "=== 3. Hente bustader by=gf og land=bf + skanna lenkjer (finnbf.py) ==="
    python3 "${SCRIPT_DIR}/finnbf.py" --datadir "${DATADIR}" --aar "${AAR}" --versjon "${VERSJON}" --workers "${WORKERS}" --pause "${PAUSE}"
    wc -l "${OUT_DIR}/b2d.csv"

    echo "=== 4. Hente leilegheiter for by-bustader gf (finnlf.py) ==="
    python3 "${SCRIPT_DIR}/finnlf.py" --datadir "${DATADIR}" --aar "${AAR}" --versjon "${VERSJON}" --workers "${WORKERS}" --pause "${PAUSE}"
    wc -l "${OUT_DIR}/lid.csv" "${OUT_DIR}/hidg.csv"

    echo "=== 5. Hente alle personar frå by (ftpers50.py --type by) ==="
    python3 "${SCRIPT_DIR}/ftpers50.py" --datadir "${DATADIR}" --aar "${AAR}" --versjon "${VERSJON}" --type by --pause "${PAUSE}"
    wc -l "${OUT_DIR}/personby.jsonl"

    echo "=== 6. Hente alle personar frå landsbygd (ftpers50.py --type land) ==="
    python3 "${SCRIPT_DIR}/ftpers50.py" --datadir "${DATADIR}" --aar "${AAR}" --versjon "${VERSJON}" --type land --pause "${PAUSE}"
    wc -l "${OUT_DIR}/personland.jsonl"

    echo "Pipeline ferdig, maskina kan no sove."
}

if command -v systemd-inhibit >/dev/null 2>&1; then
    export SCRIPT_DIR AAR VERSJON DATADIR PAUSE WORKERS OUT_DIR
    export -f run_pipeline
    systemd-inhibit --who="Folketellings-pipeline" --why="Prosessering og API-kall" --what=idle:sleep \
        bash -c "set -euo pipefail; run_pipeline"
else
    run_pipeline
fi
