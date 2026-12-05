#!/usr/bin/env python3
"""Visualisations GES & Climat (Etudiant 3, Jour 7).

Genere les graphiques haute resolution (300 DPI) et les tableaux CSV de synthese
a partir des sorties MapReduce de :
  - GhgBySourceJob        (<input>/by_source/part-r-*)
  - GhgTopEmittersJob     (<input>/top_emitters/details/part-r-* et rankings/part-r-*)
  - GhgTempCorrelationJob (<input>/correlation/joined/part-r-* et correlations/part-r-*)

Usage :
    python3 viz/ghg_plots.py
    python3 viz/ghg_plots.py --input output/ghg_climate --output report/ghg_climate/figures
"""
import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np
import pandas as pd


PALETTE_SOURCES = {
    "coal": ("#2B2D42", "Charbon"),
    "oil": ("#D95F02", "Petrole"),
    "gas": ("#1B9E77", "Gaz naturel"),
    "cement": ("#7570B3", "Ciment"),
    "flaring": ("#E7298A", "Torchage"),
    "luc": ("#66A61E", "Usage des sols (LUC)"),
}

COULEURS_REGIONS = {
    "Asia": "#D95F02",
    "North America": "#1F78B4",
    "Europe": "#33A02C",
    "Africa": "#E31A1C",
    "South America": "#6A3D9A",
    "Oceania": "#B15928",
}

NOMS_REGIONS_FR = {
    "Asia": "Asie",
    "North America": "Amerique du Nord",
    "Europe": "Europe",
    "Africa": "Afrique",
    "South America": "Amerique du Sud",
    "Oceania": "Oceanie",
}

NOMS_PAYS_FR = {
    "China": "Chine",
    "United States": "Etats-Unis",
    "India": "Inde",
    "Russia": "Russie",
    "Japan": "Japon",
    "Germany": "Allemagne",
    "United Kingdom": "Royaume-Uni",
    "France": "France",
    "Brazil": "Bresil",
    "Iran": "Iran",
    "Indonesia": "Indonesie",
    "Saudi Arabia": "Arabie saoudite",
    "South Korea": "Coree du Sud",
    "Canada": "Canada",
    "Australia": "Australie",
    "Qatar": "Qatar",
    "Bahrain": "Bahrein",
    "Brunei": "Brunei",
    "Kuwait": "Koweit",
    "Trinidad and Tobago": "Trinite-et-Tobago",
    "United Arab Emirates": "Emirats arabes unis",
    "Sint Maarten (Dutch part)": "Saint-Martin (NL)",
    "Oman": "Oman",
    "South Africa": "Afrique du Sud",
    "World": "Monde",
}


def traduire_pays(nom: str) -> str:
    return NOMS_PAYS_FR.get(nom, nom)


def lire_parts_tsv(dossier: Path, colonnes: list) -> pd.DataFrame:
    fichiers = sorted(dossier.glob("part-r-*"))
    if not fichiers:
        raise FileNotFoundError(f"Aucun fichier part-r-* trouve dans {dossier}")
    frames = []
    for fichier in fichiers:
        df = pd.read_csv(
            fichier,
            sep="\t",
            header=None,
            names=colonnes,
            keep_default_na=True,
            na_values=[""],
        )
        frames.append(df)
    return pd.concat(frames, ignore_index=True)


def configurer_style() -> None:
    plt.rcParams.update({
        "figure.facecolor": "white",
        "axes.facecolor": "#FAFAFA",
        "axes.edgecolor": "#CCCCCC",
        "axes.grid": True,
        "grid.color": "#E0E0E0",
        "grid.linestyle": "--",
        "grid.linewidth": 0.6,
        "font.size": 10,
        "axes.titlesize": 12,
        "axes.titleweight": "bold",
        "axes.labelsize": 10,
        "legend.frameon": True,
        "legend.facecolor": "white",
        "legend.edgecolor": "#CCCCCC",
    })


def tracer_sources_aire_empilee(df_sources: pd.DataFrame, sortie: Path) -> None:
    """Graphique 1 : aire empilee des sources mondiales de CO2 (1960-2024)."""
    df_w = df_sources[df_sources["granularity"] == "WORLD_YEAR"].copy()
    df_w["year"] = df_w["period"].astype(int)
    df_w = df_w[(df_w["year"] >= 1960) & (df_w["year"] <= 2024)].sort_values("year")

    annees = df_w["year"].values
    ordre = ["coal", "oil", "gas", "cement", "flaring", "luc"]
    series = [df_w[col].fillna(0.0).values / 1000.0 for col in ordre]
    couleurs = [PALETTE_SOURCES[col][0] for col in ordre]
    etiquettes = [PALETTE_SOURCES[col][1] for col in ordre]

    fig, ax = plt.subplots(figsize=(11.5, 6.2))
    ax.stackplot(annees, series, labels=etiquettes, colors=couleurs, alpha=0.88)

    total_2024 = sum(s[-1] for s in series)
    fossil_2024 = sum(s[-1] for s in series[:5])
    ax.annotate(
        f"2024 : {total_2024:.1f} Gt CO2\n(dont {fossil_2024:.1f} Gt fossile + ciment)",
        xy=(2024, total_2024),
        xytext=(2003, total_2024 * 0.96),
        fontsize=9.5,
        fontweight="bold",
        bbox=dict(boxstyle="round,pad=0.35", facecolor="white", edgecolor="#555555"),
        arrowprops=dict(arrowstyle="->", color="#333333", lw=1.2),
    )

    ax.set_title("Emissions mondiales de CO2 par source (1960-2024)")
    ax.set_xlabel("Annee")
    ax.set_ylabel("Emissions annuelles (Gt CO2 / an)")
    ax.set_xlim(1960, 2024)
    ax.set_ylim(0, max(sum(series)) * 1.12)
    ax.legend(loc="upper left", ncol=2, fontsize=9.5)
    fig.tight_layout()
    fig.savefig(sortie / "01_emissions_par_source_aire_empilee.png", dpi=300)
    plt.close(fig)


def tracer_sources_regions_decennies(df_sources: pd.DataFrame, sortie: Path) -> None:
    """Graphique 2 : repartition regionale des sources de CO2 par decennie (1960s-2020s)."""
    df_r = df_sources[df_sources["granularity"] == "REGION_DECADE"].copy()
    decennies = ["1960s", "1970s", "1980s", "1990s", "2000s", "2010s", "2020s"]
    regions = ["Asia", "North America", "Europe", "Africa", "South America", "Oceania"]
    df_r = df_r[df_r["period"].isin(decennies) & df_r["region"].isin(regions)].copy()

    # Moyenne annuelle sur la decennie (2020s couvre 6 annees : 2020-2025)
    nb_annees = {d: 10.0 for d in decennies}
    nb_annees["2020s"] = 6.0
    df_r["nb_annees"] = df_r["period"].map(nb_annees)

    ordre = ["coal", "oil", "gas", "cement", "flaring", "luc"]
    fig, axes = plt.subplots(2, 3, figsize=(14, 8), sharey=False)
    axes = axes.flatten()

    for idx, region in enumerate(regions):
        ax = axes[idx]
        sub = df_r[df_r["region"] == region].set_index("period").reindex(decennies).fillna(0.0)
        x = np.arange(len(decennies))
        bas_pos = np.zeros(len(decennies))
        bas_neg = np.zeros(len(decennies))

        for col in ordre:
            vals = (sub[col].values / sub["nb_annees"].replace(0, 1).values) / 1000.0
            couleur, label = PALETTE_SOURCES[col]
            pos = np.where(vals >= 0, vals, 0.0)
            neg = np.where(vals < 0, vals, 0.0)
            ax.bar(x, pos, bottom=bas_pos, color=couleur, label=label if idx == 0 else None, width=0.68)
            if np.any(neg < 0):
                ax.bar(x, neg, bottom=bas_neg, color=couleur, width=0.68)
                bas_neg += neg
            bas_pos += pos

        ax.axhline(0, color="#444444", linewidth=0.8)
        ax.set_title(NOMS_REGIONS_FR.get(region, region))
        ax.set_xticks(x)
        ax.set_xticklabels(decennies, rotation=35, fontsize=8.5)
        if idx % 3 == 0:
            ax.set_ylabel("Moyenne annuelle (Gt CO2 / an)")

    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", ncol=6, bbox_to_anchor=(0.5, 0.99), fontsize=9.5)
    fig.suptitle("Emissions moyennes annuelles de CO2 par source et grande region (1960s-2020s)",
                 fontsize=13.5, fontweight="bold", y=1.03)
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(sortie / "02_emissions_par_source_regions_decennies.png", dpi=300, bbox_inches="tight")
    plt.close(fig)


def tracer_top10_emetteurs(df_rankings: pd.DataFrame, sortie: Path) -> None:
    """Graphique 3 : Top 10 pays emetteurs (CO2 2024, CO2 cumule, CO2 par habitant 2024)."""
    configs = [
        ("TOP_RECENT_CO2", "Top 10 annuel (CO2, 2024)", "Emissions (Gt CO2 / an)", 1000.0, "#D95F02"),
        ("TOP_CUMULATIVE_CO2", "Top 10 cumule (CO2, 1750-2025)", "Cumul (Gt CO2)", 1000.0, "#2B2D42"),
        ("TOP_PER_CAPITA_CO2", "Top 10 par habitant (CO2, 2024)", "Emissions (t CO2 / hab.)", 1.0, "#1B9E77"),
    ]

    fig, axes = plt.subplots(1, 3, figsize=(15.5, 5.8))
    for ax, (cat, titre, xlabel, diviseur, couleur) in zip(axes, configs):
        sub = df_rankings[df_rankings["category"] == cat].sort_values("rank").head(10).copy()
        sub = sub.iloc[::-1]
        noms = [traduire_pays(c) for c in sub["country"]]
        valeurs = sub["value"].values / diviseur

        bars = ax.barh(noms, valeurs, color=couleur, alpha=0.88, height=0.68)
        ax.set_title(titre, fontsize=11)
        ax.set_xlabel(xlabel)
        ax.set_xlim(0, max(valeurs) * 1.22)

        for bar, val in zip(bars, valeurs):
            ax.text(
                val + max(valeurs) * 0.02,
                bar.get_y() + bar.get_height() / 2.0,
                f"{val:.1f}",
                va="center",
                fontsize=8.8,
                fontweight="bold",
                color="#222222",
            )

    fig.suptitle("Principaux pays emetteurs de CO2 : volume annuel, responsabilite historique et intensite par habitant",
                 fontsize=13, fontweight="bold", y=1.02)
    fig.tight_layout()
    fig.savefig(sortie / "03_top10_emetteurs_total_vs_habitant.png", dpi=300, bbox_inches="tight")
    plt.close(fig)


def tracer_evolution_gaz(df_details: pd.DataFrame, sortie: Path) -> None:
    """Graphique 4 : evolution mondiale des gaz (CO2, CH4, N2O, Total GES) de 1960 a 2024."""
    df_g = df_details[df_details["record_type"] == "GAS_TREND_YEAR"].copy()
    df_g["year"] = df_g["col2"].astype(int)
    df_g["co2"] = df_g["col3"].astype(float) / 1000.0
    df_g["ch4"] = df_g["col4"].astype(float) / 1000.0
    df_g["n2o"] = df_g["col5"].astype(float) / 1000.0
    df_g["total_ghg"] = df_g["col6"].astype(float) / 1000.0
    df_g = df_g[(df_g["year"] >= 1960) & (df_g["year"] <= 2024)].sort_values("year")

    fig, ax = plt.subplots(figsize=(11, 5.8))
    ax.plot(df_g["year"], df_g["total_ghg"], label="Total GES (incl. LUC)", color="#111111", lw=2.4)
    ax.plot(df_g["year"], df_g["co2"], label="CO2 fossile et ciment", color="#D95F02", lw=2.2)
    ax.plot(df_g["year"], df_g["ch4"], label="Methane (CH4, eq. CO2)", color="#1B9E77", lw=2.0)
    ax.plot(df_g["year"], df_g["n2o"], label="Protoxyde d'azote (N2O, eq. CO2)", color="#7570B3", lw=2.0)

    dernier = df_g.iloc[-1]
    for col, nom, dec_y in [
        ("total_ghg", f"Total GES : {dernier['total_ghg']:.1f} Gt", 0.9),
        ("co2", f"CO2 : {dernier['co2']:.1f} Gt", 0.9),
        ("ch4", f"CH4 : {dernier['ch4']:.1f} Gt", 0.9),
        ("n2o", f"N2O : {dernier['n2o']:.1f} Gt", 0.9),
    ]:
        ax.annotate(
            nom,
            xy=(dernier["year"], dernier[col]),
            xytext=(dernier["year"] - 14, dernier[col] + dec_y),
            fontsize=8.8,
            fontweight="bold",
            arrowprops=dict(arrowstyle="->", color="#666666", lw=0.8),
        )

    ax.set_title("Evolution mondiale des principaux gaz a effet de serre (1960-2024)")
    ax.set_xlabel("Annee")
    ax.set_ylabel("Emissions (Gt eq. CO2 / an)")
    ax.set_xlim(1960, 2025)
    ax.set_ylim(0, df_g["total_ghg"].max() * 1.12)
    ax.legend(loc="upper left", fontsize=9.5)
    fig.tight_layout()
    fig.savefig(sortie / "04_evolution_gaz_co2_ch4_n2o.png", dpi=300)
    plt.close(fig)


def tracer_correlation_mondiale(df_joined: pd.DataFrame, df_corr: pd.DataFrame, sortie: Path) -> None:
    """Graphique 5 : anomalies de temperature FAOSTAT vs emissions GES cumulees (1961-2024)."""
    df_w = df_joined[df_joined["scope"] == "WORLD"].copy()
    df_w["year"] = df_w["year"].astype(int)
    df_w["co2"] = df_w["co2"].astype(float)
    df_w["fao_temp_change"] = df_w["fao_temp_change"].astype(float)
    df_w = df_w[(df_w["year"] >= 1961) & (df_w["year"] <= 2024)].sort_values("year")
    df_w["cumul_co2_gt"] = df_w["co2"].cumsum() / 1000.0
    df_w["temp_roll5"] = df_w["fao_temp_change"].rolling(5, center=True, min_periods=1).mean()

    world_stats = df_corr[df_corr["scope"] == "WORLD"].iloc[0]
    r_cum = float(world_stats["r_cumul_co2"])
    r2_cum = float(world_stats["r2_cumul_co2"])
    r_ann = float(world_stats["r_annual_co2"])

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14.5, 5.8))

    # Panneau gauche : serie temporelle double axe
    l1 = ax1.bar(
        df_w["year"], df_w["fao_temp_change"],
        color=["#D73027" if t >= 0 else "#4575B4" for t in df_w["fao_temp_change"]],
        alpha=0.55, width=0.8, label="Anomalie annuelle FAOSTAT (deg. C)"
    )
    l2, = ax1.plot(df_w["year"], df_w["temp_roll5"], color="#990000", lw=2.2,
                   label="Moyenne glissante 5 ans (deg. C)")
    ax1.axhline(0, color="#444444", lw=0.8)
    ax1.set_xlabel("Annee")
    ax1.set_ylabel("Anomalie de temperature terrestre (deg. C vs 1951-1980)", color="#990000")
    ax1.tick_params(axis="y", labelcolor="#990000")
    ax1.set_title("Evolution conjointe : CO2 cumule et anomalie thermique (1961-2024)")

    ax1_r = ax1.twinx()
    ax1_r.grid(False)
    l3, = ax1_r.plot(df_w["year"], df_w["cumul_co2_gt"], color="#1F4E79", lw=2.4, linestyle="--",
                     label="CO2 cumule depuis 1961 (Gt CO2)")
    ax1_r.set_ylabel("Emissions cumulees de CO2 depuis 1961 (Gt CO2)", color="#1F4E79")
    ax1_r.tick_params(axis="y", labelcolor="#1F4E79")

    handles = [l1, l2, l3]
    labels = [h.get_label() for h in handles]
    ax1.legend(handles, labels, loc="upper left", fontsize=8.5)

    # Panneau droit : nuage de points + regression lineaire
    x = df_w["cumul_co2_gt"].values
    y = df_w["fao_temp_change"].values
    sc = ax2.scatter(x, y, c=df_w["year"].values, cmap="viridis", s=45, edgecolor="white", linewidth=0.5)
    pente, intercept = np.polyfit(x, y, 1)
    x_line = np.linspace(x.min(), x.max(), 100)
    ax2.plot(x_line, pente * x_line + intercept, color="#C0392B", lw=2.2,
             label=f"Regression : +{pente * 1000.0:.2f} deg. C / 1000 Gt CO2")

    cbar = fig.colorbar(sc, ax=ax2)
    cbar.set_label("Annee")

    ax2.text(
        0.04, 0.94,
        f"Correlation de Pearson (CO2 cumule) :\nr = {r_cum:.3f}  |  R2 = {r2_cum:.3f}\n"
        f"Correlation (CO2 annuel) : r = {r_ann:.3f}",
        transform=ax2.transAxes,
        va="top",
        fontsize=9.5,
        fontweight="bold",
        bbox=dict(boxstyle="round,pad=0.4", facecolor="white", edgecolor="#555555"),
    )
    ax2.set_title("Relation lineaire entre CO2 cumule et rechauffement mondial")
    ax2.set_xlabel("CO2 cumule depuis 1961 (Gt CO2)")
    ax2.set_ylabel("Anomalie de temperature FAOSTAT (deg. C)")
    ax2.legend(loc="lower right", fontsize=9)

    fig.tight_layout()
    fig.savefig(sortie / "05_correlation_ges_temperature_mondiale.png", dpi=300)
    plt.close(fig)


def tracer_anomalies_top_pays(df_corr: pd.DataFrame, sortie: Path) -> None:
    """Graphique 6 : rechauffement et correlation GES/temperature sur les grands pays."""
    cibles = ["WRL", "DEU", "FRA", "CHN", "USA", "BRA", "JPN", "GBR", "CAN", "AUS", "IND", "ZAF"]
    sub = df_corr[df_corr["iso_code"].isin(cibles)].copy()
    for col in ["delta_temp", "r_annual_co2", "r_cumul_co2", "mean_temp_2015_2024"]:
        sub[col] = pd.to_numeric(sub[col], errors="coerce")
    sub = sub.dropna(subset=["delta_temp"]).sort_values("delta_temp", ascending=True)
    noms = [traduire_pays(c) for c in sub["country"]]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14.5, 5.8))

    # Panneau gauche : delta de rechauffement 2015-2024 vs 1961-1990
    couleurs = ["#111111" if iso == "WRL" else "#D73027" for iso in sub["iso_code"]]
    bars = ax1.barh(noms, sub["delta_temp"], color=couleurs, alpha=0.85, height=0.66)
    ax1.set_title("Rechauffement observe : 2015-2024 vs 1961-1990")
    ax1.set_xlabel("Hausse moyenne de temperature (deg. C)")
    ax1.set_xlim(0, sub["delta_temp"].max() * 1.22)
    for bar, val in zip(bars, sub["delta_temp"]):
        ax1.text(val + 0.04, bar.get_y() + bar.get_height() / 2.0,
                 f"+{val:.2f} C", va="center", fontsize=8.8, fontweight="bold")

    # Panneau droit : r(CO2 annuel) vs r(CO2 cumule)
    y_pos = np.arange(len(sub))
    h = 0.36
    ax2.barh(y_pos + h / 2, sub["r_cumul_co2"], height=h, color="#1B9E77",
             label="r (CO2 cumule vs anomalie T)")
    ax2.barh(y_pos - h / 2, sub["r_annual_co2"], height=h, color="#7570B3",
             label="r (CO2 annuel vs anomalie T)")
    ax2.axvline(0, color="#333333", lw=0.9)
    ax2.set_yticks(y_pos)
    ax2.set_yticklabels(noms)
    ax2.set_xlim(-1.05, 1.05)
    ax2.set_xlabel("Coefficient de correlation de Pearson (r)")
    ax2.set_title("CO2 annuel vs CO2 cumule : effet des emissions historiques")
    ax2.legend(loc="lower left", fontsize=8.8)

    fig.suptitle("Impact climatique par pays : le rechauffement suit le cumul mondial meme quand les emissions nationales baissent",
                 fontsize=12.5, fontweight="bold", y=1.02)
    fig.tight_layout()
    fig.savefig(sortie / "06_anomalies_temperature_top_pays.png", dpi=300, bbox_inches="tight")
    plt.close(fig)


def exporter_tableaux_csv(df_sources: pd.DataFrame, df_rankings: pd.DataFrame,
                          df_details: pd.DataFrame, df_corr: pd.DataFrame, sortie: Path) -> None:
    """Exporte des tableaux CSV propres pour insertion directe dans le rapport."""
    df_sources[df_sources["granularity"] == "WORLD_DECADE"].sort_values("period").to_csv(
        sortie / "sources_mondiales_par_decennie.csv", index=False
    )
    df_sources[df_sources["granularity"] == "REGION_DECADE"].sort_values(["region", "period"]).to_csv(
        sortie / "sources_regionales_par_decennie.csv", index=False
    )
    df_rankings.sort_values(["category", "rank"]).to_csv(
        sortie / "top15_emetteurs.csv", index=False
    )
    df_gas = df_details[df_details["record_type"] == "GAS_TREND_YEAR"].copy()
    df_gas = df_gas.rename(columns={
        "col1": "scope", "col2": "year", "col3": "co2_mt", "col4": "methane_mt_co2e",
        "col5": "nitrous_oxide_mt_co2e", "col6": "total_ghg_mt_co2e", "col7": "countries_reporting"
    })[["scope", "year", "co2_mt", "methane_mt_co2e", "nitrous_oxide_mt_co2e",
        "total_ghg_mt_co2e", "countries_reporting"]]
    df_gas["year"] = df_gas["year"].astype(int)
    df_gas.sort_values("year").to_csv(sortie / "evolution_gaz_annuelle.csv", index=False)

    df_corr.sort_values(["scope", "country"], ascending=[False, True]).to_csv(
        sortie / "correlations_ges_temperature.csv", index=False
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Generation des visualisations GES & Climat (Etudiant 3)")
    parser.add_argument("--input", default="output/ghg_climate",
                        help="dossier racine des sorties MapReduce (defaut : output/ghg_climate)")
    parser.add_argument("--output", default="report/ghg_climate/figures",
                        help="dossier de sortie des figures PNG et CSV (defaut : report/ghg_climate/figures)")
    args = parser.parse_args()

    racine = Path(args.input)
    sortie = Path(args.output)
    sortie.mkdir(parents=True, exist_ok=True)
    configurer_style()

    cols_sources = [
        "granularity", "region", "period", "coal", "oil", "gas", "cement", "flaring", "luc",
        "fossil_sum", "total_with_luc", "co2_reported", "dominant_source", "country_records"
    ]
    cols_rankings = ["category", "rank", "iso_code", "country", "region", "reference_year", "value"]
    cols_details = ["record_type"] + [f"col{i}" for i in range(1, 15)]
    cols_joined = [
        "scope", "iso_code", "country", "year", "co2", "total_ghg",
        "temp_from_ghg", "fao_temp_change", "months_count"
    ]
    cols_corr = [
        "scope", "iso_code", "country", "n_years", "year_min", "year_max",
        "r_annual_co2", "r2_annual_co2", "r_cumul_co2", "r2_cumul_co2",
        "r_annual_ghg", "slope_deg_per_gt_cumul",
        "mean_temp_1961_1990", "mean_temp_2015_2024", "delta_temp"
    ]

    df_sources = lire_parts_tsv(racine / "by_source", cols_sources)
    df_rankings = lire_parts_tsv(racine / "top_emitters" / "rankings", cols_rankings)
    df_details = lire_parts_tsv(racine / "top_emitters" / "details", cols_details)
    df_joined = lire_parts_tsv(racine / "correlation" / "joined", cols_joined)
    df_corr = lire_parts_tsv(racine / "correlation" / "correlations", cols_corr)

    tracer_sources_aire_empilee(df_sources, sortie)
    tracer_sources_regions_decennies(df_sources, sortie)
    tracer_top10_emetteurs(df_rankings, sortie)
    tracer_evolution_gaz(df_details, sortie)
    tracer_correlation_mondiale(df_joined, df_corr, sortie)
    tracer_anomalies_top_pays(df_corr, sortie)
    exporter_tableaux_csv(df_sources, df_rankings, df_details, df_corr, sortie)

    pngs = sorted(sortie.glob("*.png"))
    csvs = sorted(sortie.glob("*.csv"))
    print(f"OK : {len(pngs)} figures PNG et {len(csvs)} tableaux CSV generes dans {sortie}")
    for f in pngs + csvs:
        print(f"  - {f.name}")


if __name__ == "__main__":
    main()
