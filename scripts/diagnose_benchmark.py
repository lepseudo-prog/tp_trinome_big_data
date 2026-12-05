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

