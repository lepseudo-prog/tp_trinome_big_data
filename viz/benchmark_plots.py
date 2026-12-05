from pathlib import Path
import re
import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
LOGS = ROOT / "logs/benchmarks"
OUTPUT = ROOT / "report/figures"

OUTPUT.mkdir(parents=True, exist_ok=True)

rows = []

for file in sorted(LOGS.glob("*.log")):

    match = re.fullmatch(
        r"r(\d+)_c(true|false)_run(\d+)",
        file.stem
    )

    if not match:
        continue

    reducers, combiner, run = match.groups()
    text = file.read_text()

    def counter(pattern):
        values = re.findall(pattern, text, re.MULTILINE)
        return values[-1]

    rows.append({
        "reducers": int(reducers),
        "combiner": combiner == "true",
        "run": int(run),
        "time": float(
            counter(r"^real ([\d.,]+)").replace(",", ".")
        ),
        "shuffle_bytes": int(
            counter(r"Reduce shuffle bytes=(\d+)")
        ),
        "reduce_input_records": int(
            counter(r"Reduce input records=(\d+)")
        )
    })

df = pd.DataFrame(rows)

assert len(df) == 18

summary = df.groupby(
    ["reducers", "combiner"],
    as_index=False
).agg(
    mean_time=("time", "mean"),
    std_time=("time", "std"),
    shuffle_bytes=("shuffle_bytes", "mean"),
    reduce_input_records=("reduce_input_records", "mean")
)

df.to_csv(
    OUTPUT / "benchmark_raw.csv",
    index=False
)

summary.to_csv(
    OUTPUT / "benchmark_summary.csv",
    index=False
)

plt.style.use("ggplot")

for metric, ylabel, filename in [
    (
        "mean_time",
        "Temps moyen (secondes)",
        "benchmark_temps.png"
    ),
    (
        "shuffle_bytes",
        "Volume du Shuffle (Mio)",
        "benchmark_shuffle.png"
    )
]:

    pivot = summary.pivot(
        index="reducers",
        columns="combiner",
        values=metric
    )

    pivot.columns = [
        "Sans Combiner",
        "Avec Combiner"
    ]

    if metric == "shuffle_bytes":
        pivot = pivot / 1024**2

    ax = pivot.plot(
        kind="bar",
        figsize=(10, 6),
        color=["#64748b", "#16a34a"]
    )

    if metric == "shuffle_bytes":
        ax.set_yscale("log")

    ax.set_xlabel("Nombre de Reducers")
    ax.set_ylabel(ylabel)
    ax.set_title("Comparaison des performances Hadoop")
    ax.tick_params(axis="x", rotation=0)

    for bars in ax.containers:
        ax.bar_label(bars, fmt="%.3f", padding=3)

    fig = ax.get_figure()
    fig.tight_layout()
    fig.savefig(OUTPUT / filename, dpi=200)
    plt.close(fig)

print(summary.to_string(index=False))
print("\nGraphiques et statistiques generes.")
