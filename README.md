# dascrape

Skript for å hente transkriberte teljingsdata og kople dei til skanna bilete-ID-ar (`ft...`/`fs...`) frå Digitalarkivet, med versjonerte utdatakatalogar (t.d. `1920/v03/`).

## Skript

- `finnkid.py` — Hentar alle kjelde-ID-ar for eit teljingsår (`kidtab.csv`), inkludert både transkriberte og berre skanna kjelder.
- `finnkomm.py` — Hentar `Hovedliste`-side og `ftid` per kommune (`komm<aar>.csv`).
- `finnscanrefs.py` — Hentar heile innhaldstabellen frå `ft/contents/<kid>` og kategoriserer `Listetype` med OS-sikre mappenamn (`scanrefs.csv`).
- `finntk.py` — Hentar teljekretsar (`tkid.csv`) for transkriberte kjelder og koplar kvar krets til skanna `scanid`.
- `finnbf.py` — Hentar bustader (`bfid` på land, `gfid` i by) til `b2d.csv` og koplar kvar bustad til skanna `scanid` (støttar `--skip-scan` og `--kun-scan`).
- `finnlf.py` — Hentar leilegheiter (`lid.csv`) for by-bustader (`gf`) og arvar `scanid` frå bustaden.
- `ftpers50.py` — Hentar alle personar per bustad/leilegheit til `personby.jsonl` / `personland.jsonl` (handterer >50 personar, dobbelt-koda JSON og `scanid`).
- `hentbilder.py` — Lastar ned skanna bilete frå `scanrefs.csv` til `bilder/<knr>/<kategori>/` (standard: `hovedliste`, `sammendrag`, `kretslister`, `skipslister`).
- `da.sh` — Køyrer heile tekst-pipelinen i rekkjefølgje (`./da.sh [år] [versjon]`).

## Bruk

```bash
./da.sh 1920 v03
python3 hentbilder.py --datadir /home/arne/censhwr/dadata --aar 1920 --versjon v03
```
