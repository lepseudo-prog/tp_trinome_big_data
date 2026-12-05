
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
