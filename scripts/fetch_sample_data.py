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

Identifiants en français ; les options de la ligne de commande restent en anglais.
"""
import argparse
import csv
import io
import urllib.request
import zipfile
from pathlib import Path

# Ozone (paramètre 44201), quotidien, année 2023 — ~4,4 MB compressé
URL_EPA = "https://aqs.epa.gov/aqsweb/airdata/daily_44201_2023.zip"
# CO2 par pays depuis 1751 — ~4,2 MB
URL_OWID = "https://raw.githubusercontent.com/owid/co2-data/master/owid-co2-data.csv"
# Variation de température par pays/mois — ~1,6 MB
URL_FAOSTAT = "https://bulks-faostat.fao.org/production/Environment_Temperature_change_E_All_Data.zip"

# Échantillon EPA : profils géographiques contrastés (côte ouest, nord-est, sud, midwest)
ETATS_EPA = {"California", "New York", "Texas", "Florida", "Ohio", "Colorado"}

# Colonnes OWID conservées pour l'analyse GES (sources d'émissions + impact climat)
COLONNES_OWID = [
    "iso_code", "country", "year", "population", "gdp",
    "co2", "co2_per_capita", "total_ghg", "methane", "nitrous_oxide",
    "coal_co2", "oil_co2", "gas_co2", "cement_co2", "flaring_co2", "land_use_change_co2",
    "temperature_change_from_ghg",
]


def telecharger(url: str) -> bytes:
    """Télécharge une URL en mémoire (fichiers de quelques Mo ici)."""
    requete = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (tp-bigdata-fetch)"})
    with urllib.request.urlopen(requete, timeout=120) as reponse:
        return reponse.read()


def echantillonner_epa(donnees: bytes, sortie: Path) -> tuple:
    """Échantillon EPA : garde uniquement les lignes des États choisis."""
    with zipfile.ZipFile(io.BytesIO(donnees)) as archive:
        nom = next(n for n in archive.namelist() if n.endswith(".csv"))
        with archive.open(nom) as fichier:
            lecteur = csv.DictReader(io.TextIOWrapper(fichier, encoding="utf-8", errors="replace"))
            champs = lecteur.fieldnames
            colonne_etat = next(c for c in champs if "State" in c and "Name" in c)
            lignes, total = [], 0
            for ligne in lecteur:
                total += 1
                if ligne[colonne_etat] in ETATS_EPA:
                    lignes.append(ligne)
    with sortie.open("w", newline="", encoding="utf-8") as fichier:
        ecrivain = csv.DictWriter(fichier, fieldnames=champs)
        ecrivain.writeheader()
        ecrivain.writerows(lignes)
    return len(lignes), total


def echantillonner_owid(donnees: bytes, sortie: Path) -> int:
    """OWID CO2 : toutes les lignes (pays x années), colonnes réduites."""
    lecteur = csv.DictReader(io.StringIO(donnees.decode("utf-8")))
    colonnes = [c for c in COLONNES_OWID if c in lecteur.fieldnames]
    lignes = [{c: ligne.get(c, "") for c in colonnes} for ligne in lecteur]
    with sortie.open("w", newline="", encoding="utf-8") as fichier:
        ecrivain = csv.DictWriter(fichier, fieldnames=colonnes)
        ecrivain.writeheader()
        ecrivain.writerows(lignes)
    return len(lignes)


def extraire_fao(donnees: bytes, sortie: Path) -> None:
    """FAOSTAT : extrait le CSV principal tel quel (format large, prêt pour MapReduce)."""
    with zipfile.ZipFile(io.BytesIO(donnees)) as archive:
        nom = next(n for n in archive.namelist() if n.endswith(".csv"))
        sortie.write_bytes(archive.read(nom))


def main() -> None:
    analyseur = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    analyseur.add_argument("--out", default="sample_data", help="dossier de sortie (défaut : sample_data)")
    options = analyseur.parse_args()
    sortie = Path(options.out)
    sortie.mkdir(parents=True, exist_ok=True)

    print("[1/3] EPA — ozone quotidien 2023 ...")
    conservees, total = echantillonner_epa(telecharger(URL_EPA), sortie / "epa_ozone_daily_2023_sample.csv")
    print(f"      {conservees:,} lignes gardées sur {total:,} (États : {', '.join(sorted(ETATS_EPA))})")

    print("[2/3] OWID — émissions CO2 par pays ...")
    n = echantillonner_owid(telecharger(URL_OWID), sortie / "owid_co2.csv")
    print(f"      {n:,} lignes (pays x années), colonnes : {', '.join(COLONNES_OWID)}")

    print("[3/3] FAOSTAT — variation de température ...")
    extraire_fao(telecharger(URL_FAOSTAT), sortie / "faostat_temperature_change.csv")
    print("      CSV extrait tel quel")

    print(f"\nOK -> {sortie.resolve()}")


if __name__ == "__main__":
    main()
