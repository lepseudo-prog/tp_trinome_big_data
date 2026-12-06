# Matthias COUDOUX - Analyse de la qualite de l'air

## Auteur

Matthias COUDOUX
Master 2 Informatique - Universite des Antilles

## Objectifs

- Analyser les donnees environnementales de l'EPA.
- Identifier les zones geographiques critiques.
- Calculer les indicateurs de concentration et d'AQI.
- Etudier les evolutions mensuelles et annuelles.
- Produire des classements et des visualisations.
- Evaluer les performances de Hadoop MapReduce.

## Environnement

- Java 17 (compilation cible Java 8)
- Maven
- Hadoop
- Python 3.9
- macOS ARM64 pour les tests locaux

## Jobs MapReduce

| Classe | Fonction |
|---|---|
| AirQualityByZoneJob | Agregation annuelle par comte et polluant |
| AirQualityTopZonesJob | Classement des zones critiques |
| AirQualityDailyJob | Agregation journaliere |
| AirQualityTemporalJob | Analyse mensuelle et annuelle |
| AirStatsWritable | Structure des statistiques intermediaires |

## Format des donnees

Fichier TSV sans en-tete, contenant neuf colonnes :

date, pollutant, state, county, lat, lon, mean_val, max_val, aqi

Les observations sans AQI sont exclues de l'analyse.
Les noms ozone et pm25 sont normalises en Ozone et PM2.5.

## Installation

    mvn clean package
    pip install -r viz/requirements.txt

## Execution locale

Apres execution du nettoyage EPA d'Orlane DRAGIN :

    INPUT="output/integration_epa_clean" \
    OUTPUT="output/collective" \
    LOGS="logs/collective" \
    bash scripts/benchmark.sh air-local

Le repertoire de sortie ne doit pas deja exister.

## Visualisations

    AIR_INPUT="$PWD/output/collective" \
    AIR_OUTPUT="$PWD/report/air_quality/collective_figures" \
    python3 viz/air_quality_plots.py

## Resultats collectifs valides

Corpus : Ozone et PM2.5, de 2021 a 2023.

- Observations nettoyees : 2 521 962
- Observations analysees : 2 505 609
- AQI manquants exclus : 16 353
- Agregats annuels par zone : 4 200
- Agregats journaliers : 1 286 611
- Agregats temporels : 50 988
- Classements : 180
- Jours-zones AQI > 100 : 13 128
- Jours-zones AQI > 150 : 2 582

## Performances

Les benchmarks individuels ont ete realises avec
1, 2 et 4 reducers, avec et sans Combiner.

Chaque configuration a ete executee trois fois,
soit 18 executions.

Le Combiner reduit de 99,83 % le nombre
d'enregistrements transmis aux reducers.

Les 18 executions ont ete validees numeriquement,
avec une tolerance pour les arrondis flottants.

## Rapports et resultats

- report/air_quality/figures/
  Resultats et benchmarks individuels.

- report/air_quality/collective_figures/
  Resultats issus du nettoyage d'Orlane DRAGIN.

- report/air_quality/rapport_Matthias_COUDOUX.pdf
  Rapport de la contribution individuelle.

## Limites

- Les benchmarks ont ete realises en mode local.
- Les visualisations ont ete validees pour Ozone et PM2.5.
- NO2 et CO restent a tester.
- L'execution distribuee HDFS/YARN reste a valider.
- Les moyennes AQI sont des indicateurs statistiques,
  et non des indices officiels calcules par comte.
- Les positions cartographiques correspondent aux
  coordonnees moyennes des observations par zone.
- Les jours-zones ne correspondent pas necessairement
  a des dates calendaires distinctes.

## Integration

La compilation avec le POM collectif et l'enchainement
EpaCleanJob vers les quatre jobs d'analyse ont ete
valides le 5 decembre 2026.
