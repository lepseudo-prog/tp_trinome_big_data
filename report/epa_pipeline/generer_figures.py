#!/usr/bin/env python3
"""Génère les figures du rapport Étudiant 1 (prétraitement EPA + benchmarks).

Lit les CSV de campagne déposés dans figures/ (exportés depuis HDFS après
exécution de scripts/benchmark.sh) et produit les PNG du rapport.

Usage :
    python report/epa_pipeline/generer_figures.py
"""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd

REPERTOIRE = Path(__file__).resolve().parent
FIGURES = REPERTOIRE / "figures"

plt.style.use("ggplot")

# ------------------------------------------------------------------ données
colonnes = {
    "echelon": "echelon",
    "reducers": "reducers",
    "combiner": "combiner",
    "duree_s": "duree_s",
    "cpu_ms": "cpu_ms",
    "octets_lus": "octets_lus",
    "pic_mem_reduce_octets": "pic_mem_reduce_octets",
    "yarn_mb_seconds": "yarn_mb_seconds",
}

camps = [FIGURES / "resultats_bench_v200_v1g.csv",
         FIGURES / "resultats_bench_v4g.csv",
         FIGURES / "resultats_bench_v4g_r2r4.csv"]
cadres = []
for fichier in camps:
    if fichier.exists():
        cadres.append(pd.read_csv(fichier, sep=","))
donnees = pd.concat(cadres, ignore_index=True)
donnees["volume_go"] = donnees["octets_lus"] / 1e9
donnees["debit_mos"] = donnees["octets_lus"] / 1e6 / donnees["duree_s"]
donnees["cpu_s"] = donnees["cpu_ms"] / 1000

# ------------------------------------------------- figure 1 : passage à l'échelle
ref = donnees[(donnees["reducers"] == 1) & (donnees["combiner"] == "off")].sort_values("volume_go")

fig, axe1 = plt.subplots(figsize=(7, 4.2))
axe1.bar(
    [f"{v:.2f} Go" for v in ref["volume_go"]],
    ref["duree_s"],
    color="#2563eb",
    width=0.5,
)
axe1.set_ylabel("Durée (s)")
axe1.set_xlabel("Volume d'entrée")
axe2 = axe1.twinx()
axe2.plot(
    range(len(ref)),
    ref["debit_mos"],
    color="#ea580c",
    marker="o",
    linewidth=2,
    label="Débit (Mo/s)",
)
axe2.set_ylabel("Débit (Mo/s)", color="#ea580c")
axe2.set_ylim(0, max(ref["debit_mos"]) * 1.3)
axe1.set_title("EpaCleanJob : passage à l'échelle en volume\n(1 reducer, sans Combiner)")
fig.tight_layout()
fig.savefig(FIGURES / "01_echelle_volume.png", dpi=150)
plt.close(fig)

# ------------------------------------------------- figure 2 : effet du Combiner
comparaison = donnees[donnees["reducers"] == 1].sort_values("volume_go")
sans_comb = comparaison[comparaison["combiner"] == "off"].reset_index(drop=True)
avec_comb = comparaison[comparaison["combiner"] == "on"].reset_index(drop=True)
positions = range(len(sans_comb))
largeur = 0.35

fig, (ax_g, ax_d) = plt.subplots(1, 2, figsize=(9, 4.2))
ax_g.bar(
    [p - largeur / 2 for p in positions],
    sans_comb["duree_s"],
    width=largeur,
    label="sans Combiner",
    color="#64748b",
)
ax_g.bar(
    [p + largeur / 2 for p in positions],
    avec_comb["duree_s"],
    width=largeur,
    label="avec Combiner",
    color="#2563eb",
)
ax_g.set_xticks(list(positions))
ax_g.set_xticklabels([f"{v:.2f} Go" for v in sans_comb["volume_go"]])
ax_g.set_ylabel("Durée (s)")
ax_g.set_title("Durée du job")
ax_g.legend()

ax_d.bar(
    [p - largeur / 2 for p in positions],
    sans_comb["yarn_mb_seconds"] / 1000,
    width=largeur,
    label="sans Combiner",
    color="#64748b",
)
ax_d.bar(
    [p + largeur / 2 for p in positions],
    avec_comb["yarn_mb_seconds"] / 1000,
    width=largeur,
    label="avec Combiner",
    color="#2563eb",
)
ax_d.set_xticks(list(positions))
ax_d.set_xticklabels([f"{v:.2f} Go" for v in sans_comb["volume_go"]])
ax_d.set_ylabel("YARN MB-seconds (milliers)")
ax_d.set_title("Ressources YARN consommées")
ax_d.legend()

fig.suptitle("Effet du Combiner (1 reducer)", y=1.02)
fig.tight_layout()
fig.savefig(FIGURES / "02_effet_combiner.png", dpi=150)
plt.close(fig)

# ------------------------------------------------- figure 3 : nombre de reducers
petits = donnees[donnees["echelon"].isin(["v200", "v1g"])]

fig, axe = plt.subplots(figsize=(7, 4.2))
for echelon, couleur in [("v200", "#2563eb"), ("v1g", "#ea580c")]:
    sous = petits[petits["echelon"] == echelon].sort_values("reducers")
    sans_comb = sous[sous["combiner"] == "off"]
    avec_comb = sous[sous["combiner"] == "on"]
    axe.plot(sans_comb["reducers"], sans_comb["duree_s"], marker="o", color=couleur,
             label=f"{echelon} — sans Combiner")
    axe.plot(avec_comb["reducers"], avec_comb["duree_s"], marker="o", linestyle="--",
             color=couleur, alpha=0.6, label=f"{echelon} — avec Combiner")
axe.set_xticks([1, 2, 4])
axe.set_xlabel("Nombre de reducers")
axe.set_ylabel("Durée (s)")
axe.set_title("Impact du nombre de reducers (pseudo-cluster mono-nœud)")
axe.legend(fontsize=8)
fig.tight_layout()
fig.savefig(FIGURES / "03_impact_reducers.png", dpi=150)
plt.close(fig)

print("Figures générées dans", FIGURES)
for png in sorted(FIGURES.glob("*.png")):
    print("  -", png.name)
