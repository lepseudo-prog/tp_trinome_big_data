import os
import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import folium

from pathlib import Path
from folium.plugins import MarkerCluster
from html import escape

# ==========================================
# CONFIGURATION
# ==========================================

ROOT = Path(__file__).resolve().parents[1]

INPUT = Path(os.environ.get("AIR_INPUT", str(ROOT / "output" / "full")))
OUTPUT = Path(os.environ.get("AIR_OUTPUT", str(ROOT / "report" / "air_quality" / "figures")))

OUTPUT.mkdir(parents=True, exist_ok=True)

plt.style.use("ggplot")

COLORS = {
    "Ozone": "#2563eb",
    "PM2.5": "#ea580c"
}

ZONE_COLUMNS = [
    "state",
    "county",
    "pollutant",
    "year",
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

TEMPORAL_COLUMNS = [
    "type"
] + ZONE_COLUMNS

TOP_COLUMNS = [
    "group_pollutant",
    "group_year",
    "criterion",
    "rank"
] + ZONE_COLUMNS


# ==========================================
# LECTURE DES RESULTATS HADOOP
# ==========================================

def load_hadoop(directory, columns):

    files = sorted(
        directory.glob("part-r-*")
    )

    if not files:
        raise FileNotFoundError(directory)

    frames = [
        pd.read_csv(
            file,
            sep="\t",
            header=None,
            names=columns
        )
        for file in files
    ]

    return pd.concat(
        frames,
        ignore_index=True
    )


zones = load_hadoop(
    INPUT / "air_by_zone",
    ZONE_COLUMNS
)

temporal = load_hadoop(
    INPUT / "air_temporal",
    TEMPORAL_COLUMNS
)

top = load_hadoop(
    INPUT / "air_top_zones",
    TOP_COLUMNS
)

annual = temporal[
    temporal["type"] == "GLOBAL_YEAR"
].copy()

monthly = temporal[
    temporal["type"] == "GLOBAL_MONTH"
].copy()

county_annual = temporal[
    temporal["type"] == "YEAR"
].copy()

annual["year"] = annual["year"].astype(int)

monthly["date"] = pd.to_datetime(
    monthly["year"],
    format="%Y-%m"
)

county_annual["year"] = (
    county_annual["year"].astype(int)
)

print("Zones :", len(zones))
print("Classements :", len(top))
print("Resultats temporels :", len(temporal))

assert annual["count"].sum() == zones["count"].sum()
assert annual["count"].sum() == monthly["count"].sum()


def save_figure(fig, filename):

    path = OUTPUT / filename

    fig.tight_layout()

    fig.savefig(
        path,
        dpi=200,
        bbox_inches="tight"
    )

    plt.close(fig)

    print("Figure :", path.name)


# ==========================================
# FIGURE 1 : EVOLUTION ANNUELLE
# ==========================================

fig, ax = plt.subplots(figsize=(10, 6))

for pollutant, group in annual.groupby("pollutant"):

    group = group.sort_values("year")

    ax.plot(
        group["year"],
        group["mean_aqi"],
        marker="o",
        linewidth=2.5,
        label=pollutant,
        color=COLORS.get(pollutant)
    )

ax.set_title("Evolution annuelle de l'AQI moyen")
ax.set_xlabel("Annee")
ax.set_ylabel("AQI moyen")
ax.set_xticks(sorted(annual["year"].unique()))
ax.set_ylim(bottom=0)
ax.legend()

save_figure(fig, "01_evolution_annuelle.png")


# ==========================================
# FIGURE 2 : EVOLUTION MENSUELLE
# ==========================================

fig, ax = plt.subplots(figsize=(14, 6))

for pollutant, group in monthly.groupby("pollutant"):

    group = group.sort_values("date")

    ax.plot(
        group["date"],
        group["mean_aqi"],
        marker="o",
        markersize=4,
        linewidth=2,
        label=pollutant,
        color=COLORS.get(pollutant)
    )

ax.set_title(
    "Evolution mensuelle de la qualite de l'air"
)

ax.set_xlabel("Date")
ax.set_ylabel("AQI moyen")
ax.legend()

fig.autofmt_xdate()

save_figure(fig, "02_evolution_mensuelle.png")


# ==========================================
# FIGURE 3 : SAISONNALITE MOYENNE
# ==========================================

seasonal = monthly.copy()

seasonal["month"] = seasonal["date"].dt.month

seasonal["weighted_aqi"] = (
    seasonal["mean_aqi"] * seasonal["count"]
)

seasonal = seasonal.groupby(
    ["pollutant", "month"],
    as_index=False
).agg(
    weighted_aqi=("weighted_aqi", "sum"),
    count=("count", "sum")
)

seasonal["mean_aqi"] = (
    seasonal["weighted_aqi"] / seasonal["count"]
)

fig, ax = plt.subplots(figsize=(12, 6))

for pollutant, group in seasonal.groupby("pollutant"):

    group = group.sort_values("month")

    ax.plot(
        group["month"],
        group["mean_aqi"],
        marker="o",
        linewidth=2.5,
        label=pollutant,
        color=COLORS.get(pollutant)
    )

ax.set_xticks(range(1, 13))

ax.set_xticklabels([
    "Jan", "Fev", "Mar", "Avr",
    "Mai", "Juin", "Juil", "Aout",
    "Sept", "Oct", "Nov", "Dec"
])

ax.set_title("Saisonnalite moyenne - 2021 a 2023")
ax.set_ylabel("AQI moyen pondere")
ax.legend()

save_figure(fig, "03_saisonnalite.png")


# ==========================================
# FIGURES 4 ET 5 : JOURS CRITIQUES
# ==========================================

for threshold in [100, 150]:

    column = f"above{threshold}"

    pivot = annual.pivot(
        index="year",
        columns="pollutant",
        values=column
    )

    fig, ax = plt.subplots(figsize=(10, 6))

    pivot.plot(
        kind="bar",
        ax=ax,
        color=[
            COLORS.get(p)
            for p in pivot.columns
        ]
    )

    ax.set_title(
        f"Jours-zones avec AQI > {threshold}"
    )

    ax.set_xlabel("Annee")
    ax.set_ylabel("Nombre de jours-zones")
    ax.tick_params(axis="x", rotation=0)

    save_figure(
        fig,
        f"04_jours_critiques_{threshold}.png"
    )


# ==========================================
# FIGURE 6 : DEPASSEMENTS MENSUELS
# ==========================================

fig, ax = plt.subplots(figsize=(14, 6))

for pollutant, group in monthly.groupby("pollutant"):

    group = group.sort_values("date")

    ax.plot(
        group["date"],
        group["above100"],
        marker="o",
        linewidth=2,
        label=pollutant,
        color=COLORS.get(pollutant)
    )

ax.set_title("Evolution des episodes critiques")
ax.set_ylabel("Jours-zones AQI > 100")
ax.set_xlabel("Date")
ax.legend()

fig.autofmt_xdate()

save_figure(fig, "05_depassements_mensuels.png")


# ==========================================
# FIGURES 7 A 18 : TOP 15 DES COMTES
# ==========================================

for (pollutant, year, criterion), group in top.groupby(
    ["group_pollutant", "group_year", "criterion"]
):

    score = (
        "mean_aqi"
        if criterion == "MEAN_AQI"
        else "max_aqi"
    )

    group = group.sort_values(
        "rank",
        ascending=False
    ).copy()

    labels = (
        group["county"]
        + " ("
        + group["state"]
        + ")"
    )

    fig, ax = plt.subplots(figsize=(12, 8))

    bars = ax.barh(
        labels,
        group[score],
        color=COLORS.get(pollutant)
    )

    ax.bar_label(
        bars,
        fmt="%.1f",
        padding=3
    )

    ax.set_xlim(
        0,
        group[score].max() * 1.15
    )

    ax.set_title(
        f"Top 15 - {pollutant} - {year} - {criterion}"
    )

    ax.set_xlabel("AQI")

    name = pollutant.lower().replace(".", "")

    save_figure(
        fig,
        f"top15_{name}_{year}_{criterion.lower()}.png"
    )


# ==========================================
# FIGURES : CONCENTRATIONS ANNUELLES
# ==========================================

units = {
    "Ozone": "ppm",
    "PM2.5": "microgrammes/m3"
}

for pollutant, group in annual.groupby("pollutant"):

    group = group.sort_values("year")

    fig, ax = plt.subplots(figsize=(9, 5))

    ax.bar(
        group["year"].astype(str),
        group["mean_value"],
        color=COLORS.get(pollutant)
    )

    ax.set_title(
        f"Concentration moyenne annuelle - {pollutant}"
    )

    ax.set_ylabel(
        units.get(pollutant, "Concentration")
    )

    name = pollutant.lower().replace(".", "")

    save_figure(
        fig,
        f"concentration_{name}.png"
    )


# ==========================================
# CARTE INTERACTIVE DES COMTES
# ==========================================

def aqi_color(aqi):

    if aqi <= 50:
        return "green"
    if aqi <= 100:
        return "#eab308"
    if aqi <= 150:
        return "darkorange"
    if aqi <= 200:
        return "red"
    if aqi <= 300:
        return "purple"

    return "darkred"


air_map = folium.Map(
    location=[38, -96],
    zoom_start=5,
    tiles="OpenStreetMap"
)

for (pollutant, year), group in county_annual.groupby(
    ["pollutant", "year"]
):

    layer = folium.FeatureGroup(
        name=f"{pollutant} - {year}",
        show=(year == 2023 and pollutant == "Ozone")
    )

    cluster = layer

    for row in group.itertuples():

        popup = f"""
        <b>{escape(str(row.county))}</b><br>
        Etat : {escape(str(row.state))}<br>
        Polluant : {escape(str(row.pollutant))}<br>
        Annee : {row.year}<br>
        Observations : {row.count}<br>
        AQI moyen : {row.mean_aqi:.2f}<br>
        AQI maximal : {row.max_aqi}<br>
        Jours AQI > 100 : {row.above100}<br>
        Jours AQI > 150 : {row.above150}
        """

        folium.CircleMarker(
            location=[row.lat, row.lon],
            radius=6,
            color=aqi_color(row.max_aqi),
            fill=True,
            fill_opacity=0.75,
            tooltip=f"{row.county} - AQI max {row.max_aqi}",
            popup=folium.Popup(
                popup,
                max_width=300
            )
        ).add_to(cluster)

    layer.add_to(air_map)

legend = """
<div style="
position:fixed; bottom:30px; left:30px;
background:white; color:black; padding:12px;
border:1px solid #999; z-index:9999;
font-size:13px;">
<b>AQI maximal observe</b><br>
<span style="color:green">●</span> 0 - 50<br>
<span style="color:#eab308">●</span> 51 - 100<br>
<span style="color:darkorange">●</span> 101 - 150<br>
<span style="color:red">●</span> 151 - 200<br>
<span style="color:purple">●</span> 201 - 300<br>
<span style="color:darkred">●</span> Plus de 300<br>
<small>Position moyenne des mesures</small>
</div>
"""

air_map.get_root().html.add_child(
    folium.Element(legend)
)

folium.LayerControl().add_to(air_map)

air_map.save(
    str(OUTPUT / "carte_qualite_air.html")
)

print("Carte interactive generee.")


# ==========================================
# EXPORT DES RESULTATS POUR LE RAPPORT
# ==========================================

annual.to_csv(
    OUTPUT / "statistiques_annuelles.csv",
    index=False
)

monthly.to_csv(
    OUTPUT / "statistiques_mensuelles.csv",
    index=False
)

county_annual.to_csv(
    OUTPUT / "statistiques_comtes.csv",
    index=False
)

top.to_csv(
    OUTPUT / "top15_comtes.csv",
    index=False
)

print("\n===== GENERATION TERMINEE =====")

print(
    "Observations :",
    annual["count"].sum()
)

print(
    "Jours-zones AQI > 100 :",
    annual["above100"].sum()
)

print(
    "Jours-zones AQI > 150 :",
    annual["above150"].sum()
)

print("Resultats disponibles dans :", OUTPUT)

