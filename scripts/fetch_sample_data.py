#!/usr/bin/env python3
"""Fetch des données d'exemple (Sujet 2 — Environnement) pour tester les jobs MapReduce.

3 sources publiques, sans clé API (URLs vérifiées le 23/11/2026) :
  1. EPA     : ozone quotidien US 2023 -> échantillon de quelques États
  2. OWID    : émissions CO2 par pays/année (colonnes réduites)
  3. FAOSTAT : variation de température mondiale (CSV extrait tel quel)

Sortie dans sample_data/ (ignoré par git, régénérable à volonté).

Usage :
    python3 scripts/fetch_sample_data.py
    python3 scripts/fetch_sample_data.py --out sample_data
"""
import argparse
import csv
import io
import urllib.request
import zipfile
from pathlib import Path

# Ozone (paramètre 44201), quotidien, année 2023 — ~4,4 MB compressé
EPA_URL = "https://aqs.epa.gov/aqsweb/airdata/daily_44201_2023.zip"
# CO2 par pays depuis 1751 — ~4,2 MB
OWID_URL = "https://raw.githubusercontent.com/owid/co2-data/master/owid-co2-data.csv"
# Variation de température par pays/mois — ~1,6 MB
FAO_URL = "https://bulks-faostat.fao.org/production/Environment_Temperature_change_E_All_Data.zip"

# Échantillon EPA : profils géographiques contrastés (côte ouest, nord-est, sud, midwest)
EPA_STATES = {"California", "New York", "Texas", "Florida", "Ohio", "Colorado"}

# Colonnes OWID conservées pour l'analyse GES (sources d'émissions + impact climat)
OWID_KEEP = [
    "iso_code", "country", "year", "population", "gdp",
    "co2", "co2_per_capita", "total_ghg", "methane", "nitrous_oxide",
    "coal_co2", "oil_co2", "gas_co2", "cement_co2", "flaring_co2", "land_use_change_co2",
    "temperature_change_from_ghg",
]


def fetch(url: str) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (tp-bigdata-fetch)"})
    with urllib.request.urlopen(req, timeout=120) as r:
        return r.read()


def sample_epa(data: bytes, out: Path) -> tuple:
    """Échantillon EPA : garde uniquement les lignes des États choisis."""
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        name = next(n for n in zf.namelist() if n.endswith(".csv"))
        with zf.open(name) as f:
            reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8", errors="replace"))
            fields = reader.fieldnames
            state_col = next(c for c in fields if "State" in c and "Name" in c)
            rows, total = [], 0
            for row in reader:
                total += 1
                if row[state_col] in EPA_STATES:
                    rows.append(row)
    with out.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    return len(rows), total


def sample_owid(data: bytes, out: Path) -> int:
    """OWID CO2 : toutes les lignes (pays x années), colonnes réduites."""
    reader = csv.DictReader(io.StringIO(data.decode("utf-8")))
    keep = [c for c in OWID_KEEP if c in reader.fieldnames]
    rows = [{c: row.get(c, "") for c in keep} for row in reader]
    with out.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=keep)
        writer.writeheader()
        writer.writerows(rows)
    return len(rows)


def extract_fao(data: bytes, out: Path) -> None:
    """FAOSTAT : extrait le CSV principal tel quel (format long, prêt pour MapReduce)."""
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        name = next(n for n in zf.namelist() if n.endswith(".csv"))
        out.write_bytes(zf.read(name))


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default="sample_data", help="dossier de sortie (défaut : sample_data)")
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    print("[1/3] EPA — ozone quotidien 2023 ...")
    kept, total = sample_epa(fetch(EPA_URL), out / "epa_ozone_daily_2023_sample.csv")
    print(f"      {kept:,} lignes gardées sur {total:,} (États : {', '.join(sorted(EPA_STATES))})")

    print("[2/3] OWID — émissions CO2 par pays ...")
    n = sample_owid(fetch(OWID_URL), out / "owid_co2.csv")
    print(f"      {n:,} lignes (pays x années), colonnes : {', '.join(OWID_KEEP)}")

    print("[3/3] FAOSTAT — variation de température ...")
    extract_fao(fetch(FAO_URL), out / "faostat_temperature_change.csv")
    print("      CSV extrait tel quel")

    print(f"\nOK -> {out.resolve()}")


if __name__ == "__main__":
    main()
