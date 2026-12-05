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
