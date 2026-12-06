#!/usr/bin/env python3
"""Outils Python du projet — audit, préparation et validation (Étudiant 2).

Regroupe les utilitaires Python sous forme de sous-commandes :

    python scripts/epa_tools.py prepare            # epa_clean local depuis sample_data/ (workflow E2)
    python scripts/epa_tools.py validate-epa       # audit des CSV bruts EPA (unités, AQI > 500)
    python scripts/epa_tools.py validate-results   # validation croisée des sorties des benchmarks locaux
    python scripts/epa_tools.py diagnose-benchmark # diagnostic détaillé des écarts entre benchmarks
    python scripts/epa_tools.py diagnose-pm25      # audit du fichier PM2.5 (durées, standards, AQI absents)

Les modes prepare / validate-* / diagnose-* s'exécutent depuis la racine du
projet et s'appuient sur les répertoires locaux (sample_data/, data/epa_clean/,
output/, logs/) du workflow « local » de Matthias COUDOUX (voir README_Matthias_COUDOUX.md).
"""
import sys


# =====================================================================
# prepare — construit data/epa_clean/ (TSV du contrat) depuis sample_data/
# =====================================================================
def cmd_prepare() -> None:
    import csv
    import math
    from pathlib import Path
    from collections import Counter
    from datetime import date

    INPUT_DIR = Path("sample_data")
    OUTPUT_DIR = Path("data/epa_clean")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    global_stats = Counter()

    POLLUTANTS = {
        "44201": "Ozone",
        "88101": "PM2.5"
    }

    def clean_file(input_file):

        _, code, year = input_file.stem.split("_")

        if code not in POLLUTANTS:
            return

        pollutant = POLLUTANTS[code]

        output_file = OUTPUT_DIR / (
            f"{pollutant.lower()}_{year}.tsv"
        )

        stats = Counter()
        seen = set()

        with input_file.open(
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as src, output_file.open(
            "w",
            encoding="utf-8",
            newline=""
        ) as dst:

            reader = csv.DictReader(src)

            writer = csv.writer(
                dst,
                delimiter="\t",
                lineterminator="\n"
            )

            for row in reader:

                stats["TOTAL_ROWS"] += 1

                try:

                    day = row["Date Local"].strip()
                    state = row["State Name"].strip()
                    county = row["County Name"].strip()

                    lat = float(row["Latitude"])
                    lon = float(row["Longitude"])

                    mean = float(row["Arithmetic Mean"])
                    maximum = float(row["1st Max Value"])

                    if not row["AQI"].strip():
                        stats["AQI_MISSING"] += 1
                        continue

                    aqi = int(row["AQI"])

                    date.fromisoformat(day)

                except (ValueError, KeyError, TypeError):

                    stats["INVALID_ROWS"] += 1
                    continue

                if not all([day, state, county]):

                    stats["MISSING_VALUES"] += 1
                    continue

                if not all(
                    math.isfinite(v)
                    for v in [lat, lon, mean, maximum]
                ):

                    stats["OUTLIERS"] += 1
                    continue

                if (
                    not -90 <= lat <= 90
                    or not -180 <= lon <= 180
                    or mean < 0
                    or maximum < 0
                    or aqi < 0
                ):

                    stats["OUTLIERS"] += 1
                    continue

                key = (
                    row["State Code"],
                    row["County Code"],
                    row["Site Num"],
                    row["POC"],
                    row["Parameter Code"],
                    day
                )

                if key in seen:

                    stats["DUPLICATES"] += 1
                    continue

                seen.add(key)

                writer.writerow([
                    day,
                    pollutant,
                    state,
                    county,
                    lat,
                    lon,
                    mean,
                    maximum,
                    aqi
                ])

                stats["VALID_ROWS"] += 1

        global_stats.update(stats)

        print(f"\n===== {pollutant} {year} =====")

        for name in [
            "TOTAL_ROWS",
            "VALID_ROWS",
            "DUPLICATES",
            "MISSING_VALUES",
            "INVALID_ROWS",
            "AQI_MISSING",
            "OUTLIERS"
        ]:

            print(f"{name:20s}: {stats[name]}")

        print(
            f"Taille : "
            f"{output_file.stat().st_size / 1024**2:.2f} Mio"
        )

    for file in sorted(INPUT_DIR.glob("daily_*.csv")):

        clean_file(file)

    print("\n===== BILAN GLOBAL =====\n")

    for name, value in global_stats.items():

        print(f"{name:20s}: {value}")

    total = global_stats["TOTAL_ROWS"]
    valid = global_stats["VALID_ROWS"]

    if total > 0:

        print(
            f"\nTaux de conservation : "
            f"{100 * valid / total:.2f}%"
        )


# =====================================================================
# validate-epa — audit des CSV bruts EPA (unités, AQI > 500)
# =====================================================================
def cmd_validate_epa() -> None:
    import csv
    from pathlib import Path
    from collections import Counter

    for file in sorted(Path("sample_data").glob("daily_*.csv")):

        units = Counter()
        extreme = []

        with file.open(encoding="utf-8-sig", newline="") as src:

            reader = csv.DictReader(src)

            for row in reader:

                units[row["Units of Measure"]] += 1

                try:
                    aqi = int(row["AQI"])
                except (ValueError, TypeError):
                    continue

                if aqi > 500:
                    extreme.append({
                        "date": row["Date Local"],
                        "state": row["State Name"],
                        "county": row["County Name"],
                        "pollutant": row["Parameter Name"],
                        "mean": row["Arithmetic Mean"],
                        "max": row["1st Max Value"],
                        "aqi": aqi,
                        "duration": row["Sample Duration"],
                        "standard": row["Pollutant Standard"],
                        "event": row["Event Type"]
                    })

        print(f"\n===== {file.name} =====")

        print("\nUNITES :")

        for unit, count in units.items():
            print(unit, ":", count)

        print("\nAQI SUPERIEURS A 500 :", len(extreme))

        for row in sorted(
            extreme,
            key=lambda r: r["aqi"],
            reverse=True
        )[:10]:

            for key, value in row.items():
                print(f"{key:12s} : {value}")

            print("-" * 40)


# =====================================================================
# validate-results — validation croisée des sorties de benchmarks locaux
# =====================================================================
def cmd_validate_results() -> None:
    from pathlib import Path
    from decimal import Decimal
    from collections import Counter

    FIELDS = [
        "count",
        "mean_value",
        "max_value",
        "mean_aqi",
        "max_aqi",
        "above100",
        "above150",
        "lat",
        "lon"
    ]

    TOLERANCES = {
        "count": Decimal("0"),
        "mean_value": Decimal("0.000001"),
        "max_value": Decimal("0"),
        "mean_aqi": Decimal("0.0001"),
        "max_aqi": Decimal("0"),
        "above100": Decimal("0"),
        "above150": Decimal("0"),
        "lat": Decimal("0.000001"),
        "lon": Decimal("0.000001")
    }

    def load_results(directory):

        results = {}

        files = sorted(directory.glob("part-r-*"))

        assert files, f"Aucun resultat : {directory}"

        for file in files:

            for line in file.read_text().splitlines():

                fields = line.split("\t")

                assert len(fields) == 13

                key = tuple(fields[:4])

                assert key not in results

                results[key] = [
                    Decimal(value)
                    for value in fields[4:]
                ]

        return results

    reference = load_results(
        Path("output/full/air_by_zone")
    )

    assert len(reference) == 4200

    validated = 0
    tested = 0

    for directory in sorted(
        Path("output/benchmarks").iterdir()
    ):

        if not directory.is_dir():
            continue

        tested += 1

        results = load_results(directory)

        if results.keys() != reference.keys():

            print(directory.name, ": CLES DIFFERENTES")
            continue

        errors = 0
        rounding = Counter()

        for key in reference:

            for field, a, b in zip(
                FIELDS,
                reference[key],
                results[key]
            ):

                delta = abs(a - b)

                if delta > TOLERANCES[field]:

                    errors += 1

                    print(
                        "ERREUR :",
                        key,
                        field,
                        a,
                        b
                    )

                elif delta > 0:

                    rounding[field] += 1

        success = (directory / "_SUCCESS").exists()

        valid = errors == 0 and success

        if valid:
            validated += 1

        print(
            f"{directory.name:25s} | "
            f"{len(results)} lignes | "
            f"{sum(rounding.values())} arrondis | "
            f"{errors} erreurs | "
            f"{'OK' if valid else 'ERREUR'}"
        )

    print("\n===== BILAN FINAL =====")

    print(
        f"Executions validees : {validated}/{tested}"
    )

    assert tested == 18
    assert validated == tested

    print("VALIDATION COMPLETE")


# =====================================================================
# diagnose-benchmark — diagnostic détaillé des écarts entre benchmarks locaux
# =====================================================================
def cmd_diagnose_benchmark() -> None:
    from pathlib import Path
    from decimal import Decimal

    FIELDS = [
        "count",
        "mean_value",
        "max_value",
        "mean_aqi",
        "max_aqi",
        "above100",
        "above150",
        "lat",
        "lon"
    ]

    def load_results(directory):

        results = {}

        for file in directory.glob("part-r-*"):

            for line in file.read_text().splitlines():

                fields = line.split("\t")

                results[tuple(fields[:4])] = fields[4:]

        return results

    reference = load_results(
        Path("output/full/air_by_zone")
    )

    for name in [
        "r2_cfalse_run1",
        "r2_ctrue_run1",
        "r4_cfalse_run1",
        "r4_ctrue_run1"
    ]:

        results = load_results(
            Path("output/benchmarks") / name
        )

        differences = Counter()

        print(f"\n===== {name} =====")

        for key in reference:

            for index, (a, b) in enumerate(
                zip(reference[key], results[key])
            ):

                if Decimal(a) != Decimal(b):

                    delta = abs(Decimal(a) - Decimal(b))

                    field = FIELDS[index]

                    differences[field] += 1

                    print(
                        f"{' | '.join(key)}\n"
                        f"Champ     : {field}\n"
                        f"Reference : {a}\n"
                        f"Resultat  : {b}\n"
                        f"Ecart     : {delta}\n"
                    )

        print("Bilan :", dict(differences))


# =====================================================================
# diagnose-pm25 — audit du fichier PM2.5 (durées, standards, AQI absents)
# =====================================================================
def cmd_diagnose_pm25() -> None:
    import csv
    from pathlib import Path
    from collections import Counter

    for file in sorted(
        Path("sample_data").glob("daily_88101_*.csv")
    ):

        stats = Counter()
        durations = Counter()
        standards = Counter()
        missing_aqi = Counter()

        with file.open(
            encoding="utf-8-sig",
            newline=""
        ) as f:

            reader = csv.DictReader(f)

            for row in reader:

                stats["TOTAL"] += 1

                duration = row["Sample Duration"]
                standard = row["Pollutant Standard"]

                durations[duration] += 1
                standards[standard] += 1

                aqi = row["AQI"].strip()

                if not aqi:
                    stats["AQI_MISSING"] += 1
                    missing_aqi[(duration, standard)] += 1
                else:
                    try:
                        int(aqi)
                    except ValueError:
                        stats["AQI_INVALID"] += 1

                for field in [
                    "Latitude",
                    "Longitude",
                    "Arithmetic Mean",
                    "1st Max Value"
                ]:

                    try:
                        float(row[field])
                    except (ValueError, TypeError):
                        stats[f"INVALID_{field}"] += 1

        print(f"\n===== {file.name} =====")

        for key, value in stats.items():
            print(f"{key:25s}: {value}")

        print("\n--- DUREES DE MESURE ---")

        for key, value in durations.most_common():
            print(f"{key}: {value}")

        print("\n--- STANDARDS ---")

        for key, value in standards.most_common():
            print(f"{key}: {value}")

        print("\n--- AQI ABSENTS PAR TYPE ---")

        for key, value in missing_aqi.most_common():
            print(f"{key}: {value}")


# =====================================================================
# Répartition des sous-commandes
# =====================================================================
COMMANDES = {
    "prepare": cmd_prepare,
    "validate-epa": cmd_validate_epa,
    "validate-results": cmd_validate_results,
    "diagnose-benchmark": cmd_diagnose_benchmark,
    "diagnose-pm25": cmd_diagnose_pm25,
}


def main() -> None:
    if len(sys.argv) != 2 or sys.argv[1] not in COMMANDES:
        print(__doc__)
        raise SystemExit(2)
    COMMANDES[sys.argv[1]]()


if __name__ == "__main__":
    main()
