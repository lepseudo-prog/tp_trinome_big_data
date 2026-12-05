#!/usr/bin/env python3
"""Collecte massive EPA AirData (Etudiant 1 - J1-J2).

Telecharge les fichiers quotidiens (daily) et horaires (hourly) de l'EPA
AQS AirData pour plusieurs polluants x annees, les decompresse en CSV bruts
dans data/raw/epa/ et tient un manifeste (tailles, nombre de lignes).
Objectif : 3 a 6 Go decompresses pour les benchmarks MapReduce (J6-J10).

Format des URLs (verifiees le 05/12/2026, HTTP 200 sans cle API) :
    https://aqs.epa.gov/aqsweb/airdata/{daily|hourly}_{code}_{annee}.zip

Polluants : ozone (44201), PM2.5 (88101), NO2 (42602), CO (42101).

Usage :
    python scripts/fetch_full_epa.py --dry-run --freq both --years 2022-2024
    python scripts/fetch_full_epa.py --freq daily --years 2018-2025
    python scripts/fetch_full_epa.py --freq hourly --pollutants co --years 2023

Le script est reprisable : un CSV deja present et non vide est ignore.
100% bibliotheque standard, sans dependance.
Identifiants en francais ; les options de la ligne de commande restent en anglais.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import threading
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

URL_BASE = "https://aqs.epa.gov/aqsweb/airdata/{frequence}_{code}_{annee}.zip"

# Polluants EPA (Parameter Code)
POLLUANTS = {
    "ozone": "44201",
    "pm25": "88101",
    "no2": "42602",
    "co": "42101",
}

ENTETE_HTTP = {"User-Agent": "Mozilla/5.0 (tp-bigdata-fetch-full)"}
TAILLE_BLOC = 1 << 20  # 1 Mo
NOM_MANIFESTE = "MANIFEST.tsv"

_verrou_affichage = threading.Lock()


def afficher(message: str) -> None:
    """Affiche une ligne depuis un thread de telechargement (sans melange)."""
    with _verrou_affichage:
        print(message, flush=True)


def analyser_annees(spec: str) -> list[int]:
    """'2018-2025', '2018,2020,2023' ou melange '2018-2020,2023'."""
    annees: set[int] = set()
    for morceau in spec.split(","):
        morceau = morceau.strip()
        if "-" in morceau:
            debut, fin = morceau.split("-")
            annees.update(range(int(debut), int(fin) + 1))
        elif morceau:
            annees.add(int(morceau))
    if not annees:
        raise SystemExit(f"--years invalide : {spec!r}")
    return sorted(annees)


def taille_lisible(octets: float) -> str:
    """Taille humaine : octets -> Ko -> Mo -> Go -> To (base 1024)."""
    for unite in ("o", "Ko", "Mo", "Go"):
        if abs(octets) < 1024:
            return f"{octets:.1f} {unite}"
        octets /= 1024
    return f"{octets:.1f} To"


def construire_plan(frequences: list[str], noms_polluants: list[str], annees: list[int],
                    sortie: Path) -> list[dict]:
    """Construit la liste des telechargements (url, zip, csv)."""
    plan = []
    for frequence in frequences:
        for nom in noms_polluants:
            code = POLLUANTS[nom]
            for annee in annees:
                nom_csv = f"{frequence}_{code}_{annee}.csv"
                plan.append({
                    "nom": nom_csv,
                    "url": URL_BASE.format(frequence=frequence, code=code, annee=annee),
                    "zip": sortie / f"{nom_csv}.zip",
                    "csv": sortie / nom_csv,
                })
    return plan


def interroger_taille(url: str) -> tuple[bool, int]:
    """Taille compressée via requête HEAD (False si fichier indisponible)."""
    requete = urllib.request.Request(url, headers=ENTETE_HTTP, method="HEAD")
    try:
        with urllib.request.urlopen(requete, timeout=30) as reponse:
            return reponse.status == 200, int(reponse.headers.get("Content-Length", 0))
    except (urllib.error.HTTPError, urllib.error.URLError, OSError):
        return False, 0


def telecharger(url: str, chemin_zip: Path, nb_tentatives: int) -> int:
    """Telecharge en streaming vers chemin_zip. Retourne la taille du zip."""
    temporaire = chemin_zip.with_name(chemin_zip.name + ".part")
    derniere_erreur: Exception | None = None
    for essai in range(1, nb_tentatives + 1):
        try:
            requete = urllib.request.Request(url, headers=ENTETE_HTTP)
            with urllib.request.urlopen(requete, timeout=120) as reponse, temporaire.open("wb") as dest:
                while True:
                    bloc = reponse.read(TAILLE_BLOC)
                    if not bloc:
                        break
                    dest.write(bloc)
            temporaire.replace(chemin_zip)
            return chemin_zip.stat().st_size
        except urllib.error.HTTPError as e:
            temporaire.unlink(missing_ok=True)
            if e.code in (403, 404):
                # fichier inexistant pour ce couple (polluant, annee) : inutile de reessayer
                raise
            derniere_erreur = e
        except (urllib.error.URLError, OSError) as e:
            temporaire.unlink(missing_ok=True)
            derniere_erreur = e
        if essai < nb_tentatives:
            time.sleep(5 * essai)
    raise RuntimeError(f"echec apres {nb_tentatives} tentatives ({derniere_erreur})")


def extraire_zip(chemin_zip: Path, chemin_csv: Path) -> tuple[int, int]:
    """Extrait le CSV principal du zip. Retourne (octets, lignes)."""
    temporaire = chemin_csv.with_name(chemin_csv.name + ".part")
    with zipfile.ZipFile(chemin_zip) as archive:
        csvs = [n for n in archive.namelist() if n.lower().endswith(".csv")]
        if not csvs:
            raise RuntimeError(f"aucun CSV dans {chemin_zip.name}")
        # le CSV de donnees est le plus gros contenu de l'archive
        nom = max(csvs, key=lambda n: archive.getinfo(n).file_size)
        lignes = 0
        with archive.open(nom) as source, temporaire.open("wb") as destination:
            while True:
                bloc = source.read(TAILLE_BLOC)
                if not bloc:
                    break
                destination.write(bloc)
                lignes += bloc.count(b"\n")
    temporaire.replace(chemin_csv)
    return chemin_csv.stat().st_size, lignes


def traiter_fichier(tache: dict, garder_zip: bool, nb_tentatives: int) -> dict:
    """Telecharge + extrait une tache (skip si le CSV existe deja)."""
    resultat = dict(tache, statut="", octets_zip=0, octets_csv=0, lignes=0, secondes=0.0)
    chemin_csv: Path = tache["csv"]
    if chemin_csv.exists() and chemin_csv.stat().st_size > 0:
        resultat.update(statut="deja present (ignore)",
                        octets_csv=chemin_csv.stat().st_size)
        return resultat
    debut = time.monotonic()
    try:
        resultat["octets_zip"] = telecharger(tache["url"], tache["zip"], nb_tentatives)
        resultat["octets_csv"], resultat["lignes"] = extraire_zip(tache["zip"], chemin_csv)
    except urllib.error.HTTPError as e:
        resultat["statut"] = f"indisponible (HTTP {e.code})"
        return resultat
    except Exception as e:  # noqa: BLE001 - on journalise et on continue
        resultat["statut"] = f"ECHEC ({e})"
        return resultat
    if not garder_zip:
        tache["zip"].unlink(missing_ok=True)
    resultat["secondes"] = round(time.monotonic() - debut, 1)
    resultat["statut"] = "ok"
    return resultat


def compter_lignes(chemin: Path) -> int:
    """Compte les lignes d'un fichier texte (lecture par blocs)."""
    with chemin.open("rb") as fichier:
        return sum(bloc.count(b"\n") for bloc in iter(lambda: fichier.read(TAILLE_BLOC), b""))


def charger_manifeste(sortie: Path) -> dict[str, tuple[int, int, int]]:
    """Lit MANIFEST.tsv (colonnes en octets bruts)."""
    chemin = sortie / NOM_MANIFESTE
    manifeste: dict[str, tuple[int, int, int]] = {}
    if chemin.exists():
        for ligne in chemin.read_text(encoding="utf-8").splitlines()[1:]:
            morceaux = ligne.split("\t")
            if len(morceaux) == 4:
                try:
                    manifeste[morceaux[0]] = (int(morceaux[1]), int(morceaux[2]), int(morceaux[3]))
                except ValueError:
                    pass  # ligne corrompue : ignoree
    return manifeste


def enregistrer_manifeste(sortie: Path, manifeste: dict[str, tuple[int, int, int]]) -> None:
    """Ecrit MANIFEST.tsv (octets bruts pour un rechargement fiable)."""
    chemin = sortie / NOM_MANIFESTE
    lignes = ["fichier\tzip_octets\tcsv_octets\tlignes"]
    for nom in sorted(manifeste):
        z, c, n = manifeste[nom]
        lignes.append(f"{nom}\t{z}\t{c}\t{n}")
    chemin.write_text("\n".join(lignes) + "\n", encoding="utf-8")


def main() -> None:
    analyseur = argparse.ArgumentParser(
        description="Collecte EPA AirData massive (daily/hourly, multi-polluants, multi-annees)")
    analyseur.add_argument("--years", default="2020-2025",
                           help="annees : '2018-2025', '2020,2023', '2018-2020,2023' (defaut : 2020-2025)")
    analyseur.add_argument("--pollutants", default="ozone,pm25,no2,co",
                           help="polluants, noms ou codes (defaut : tous)")
    analyseur.add_argument("--freq", default="daily", choices=["daily", "hourly", "both"],
                           help="frequence (defaut : daily)")
    analyseur.add_argument("--out", default="data/raw/epa", help="dossier de sortie")
    analyseur.add_argument("--workers", type=int, default=3, help="telechargements paralleles (defaut : 3)")
    analyseur.add_argument("--keep-zip", action="store_true", help="conserver les zips apres extraction")
    analyseur.add_argument("--retries", type=int, default=3, help="tentatives par fichier (defaut : 3)")
    analyseur.add_argument("--dry-run", action="store_true",
                           help="afficher le plan + tailles compresses sans telecharger")
    options = analyseur.parse_args()

    frequences = ["daily", "hourly"] if options.freq == "both" else [options.freq]
    demandes = [p.strip().lower() for p in options.pollutants.split(",") if p.strip()]
    codes_vers_noms = {v: k for k, v in POLLUANTS.items()}
    noms = [codes_vers_noms.get(w, w) for w in demandes]
    inconnus = [w for w in noms if w not in POLLUANTS]
    if inconnus:
        raise SystemExit(f"polluants inconnus : {', '.join(inconnus)} "
                         f"(possibles : {', '.join(POLLUANTS)})")

    sortie = Path(options.out)
    sortie.mkdir(parents=True, exist_ok=True)
    annees = analyser_annees(options.years)
    plan = construire_plan(frequences, noms, annees, sortie)

    print(f"Plan : {len(plan)} fichiers -> {sortie.resolve()}")

    if options.dry_run:
        with concurrent.futures.ThreadPoolExecutor(max_workers=options.workers) as pool:
            tailles = list(pool.map(lambda tache: interroger_taille(tache["url"]), plan))
        total = 0
        for tache, (disponible, taille) in zip(plan, tailles):
            etat = f"{taille_lisible(taille)} compresse" if disponible else "ABSENT (404)"
            total += taille if disponible else 0
            print(f"  {tache['nom']:<28} {etat}")
        print(f"\nTotal compresse disponible : {taille_lisible(total)} "
              f"(ratio de decompression observe : x30 a x35 selon le polluant)")
        return

    debut = time.monotonic()
    manifeste = charger_manifeste(sortie)
    nb_ok = nb_ignores = nb_echecs = 0
    total_csv = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=options.workers) as pool:
        taches = {pool.submit(traiter_fichier, tache, options.keep_zip, options.retries): tache
                  for tache in plan}
        for numero, termine in enumerate(concurrent.futures.as_completed(taches), 1):
            resultat = termine.result()
            nom = resultat["nom"]
            if resultat["statut"] == "ok":
                nb_ok += 1
                manifeste[nom] = (resultat["octets_zip"], resultat["octets_csv"], resultat["lignes"])
                total_csv += resultat["octets_csv"]
                afficher(f"[{numero}/{len(plan)}] {nom} : {taille_lisible(resultat['octets_zip'])} zip "
                         f"-> {taille_lisible(resultat['octets_csv'])} csv, "
                         f"{resultat['lignes']:,} lignes ({resultat['secondes']} s)")
            elif resultat["statut"].startswith("deja"):
                nb_ignores += 1
                total_csv += resultat["octets_csv"]
                if nom not in manifeste:
                    # fichier telecharge avant la creation du manifeste : zip inconnu (0)
                    manifeste[nom] = (0, resultat["octets_csv"], compter_lignes(resultat["csv"]))
                afficher(f"[{numero}/{len(plan)}] {nom} : {resultat['statut']}")
            else:
                nb_echecs += 1
                afficher(f"[{numero}/{len(plan)}] {nom} : {resultat['statut']}")

    enregistrer_manifeste(sortie, manifeste)
    duree = time.monotonic() - debut
    print(f"\nTermine en {duree:.0f} s : {nb_ok} telecharges, {nb_ignores} ignores, "
          f"{nb_echecs} echecs. Volume CSV : {taille_lisible(total_csv)}.")
    print(f"Manifeste : {(sortie / NOM_MANIFESTE).resolve()}")
    if nb_echecs:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
