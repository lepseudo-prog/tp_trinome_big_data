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

