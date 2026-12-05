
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
