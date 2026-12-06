# Mathieu PHOULCHAND - Emissions de GES & Climat (OWID + FAOSTAT)

Journal de bord et documentation technique de la contribution de Mathieu PHOULCHAND (J2 a J12).
Complete le `README.md` principal (contrat TSV, plan d'action, sources).

## Auteur

Mathieu PHOULCHAND - Master 2 Informatique, Universite des Antilles

## 1. Perimetre couvert (J2 a J12)

| Etape | Classe / Script | Role |
|---|---|---|
| J2-J3 | `bigdata.clean.GhgClimateCleanJob` | Nettoyage OWID (`owid_clean/`) et depivotage FAOSTAT (`fao_clean/`) + Counters Hadoop |
| J4-J6 | `bigdata.ghg.RegionMapper` | Correspondance ISO-3 vers region geographique (223 pays OWID couverts) |
| J4-J6 | `bigdata.ghg.SourceStatsWritable` | Writable binaire associatif pour le Combiner de `GhgBySourceJob` |
| J4-J6 | `bigdata.ghg.GhgBySourceJob` | Agregation mondiale et regionale des emissions par source et par decennie/annee |
| J4-J6 | `bigdata.ghg.GhgTopEmittersJob` | Classements Top-N (cumule, annuel 2024, par habitant) + evolution CO2, CH4, N2O |
| J4-J6 | `bigdata.ghg.GhgTempCorrelationJob` | Jointure Reduce-Side (`MultipleInputs`) sur `(country, year)` + correlations de Pearson |
| J7 | `viz/ghg_plots.py` | Generation des 6 figures PNG (300 DPI) et 5 tableaux CSV dans `report/ghg_climate/figures/` |
| J8-J10 | `scripts/benchmark.sh ghg` | Integration validee sur cluster YARN (155 s, RC=0, compteurs identiques) |
| J11-J12 | `report/rapport_final.tex` + `report/rapport_final.pdf` | Coordination, redaction et compilation LaTeX/PDF du rapport collectif final (24 pages) |

## 2. Regles de pretraitement et ajustements de donnees

Les sorties respectent strictement le contrat TSV commun du depot (sans en-tete, sans guillemets, separateur tabulation) :

- `owid_clean/` (15 colonnes) :
  `iso_code, country, year, co2, co2_per_capita, total_ghg, methane, nitrous_oxide, coal, oil, gas, cement, flaring, luc, temp_from_ghg`
- `fao_clean/` (4 colonnes) :
  `country, year, month, temp_change`

Points techniques traites lors de l'audit des donnees brutes :

1. **Normalisation des noms de pays FAOSTAT vers OWID** : 27 pays majeurs portent des libelles differents entre les deux sources (ex. `United States of America` vs `United States`, `Russian Federation` vs `Russia`, `United Kingdom of Great Britain and Northern Ireland` vs `United Kingdom`, `Republic of Korea` vs `South Korea`, `Iran (Islamic Republic of)` vs `Iran`, `Viet Nam` vs `Vietnam`, `Turkiye` vs `Turkey`). Une table de normalisation dans `GhgClimateCleanJob` permet d'aligner **218 pays** lors de la jointure.
2. **Filtrage des mois calendaires FAOSTAT** : le CSV brut FAOSTAT contient 17 types de lignes par territoire (12 mois, 4 saisons et `Meteorological year`). Seuls les 12 mois calendaires (`01`..`12`) sont conserves dans `fao_clean/` afin d'eviter le double comptage lors des moyennes annuelles. Les agregats regionaux (`Area Code >= 5000`) sont exclus, a l'exception de `World` (code `5000`, moyenne ponderee par surface terrestre), ainsi que `China, mainland` (code `41`, redondant avec `China` code `351`).
3. **Valeurs negatives legitimes (puits de carbone)** : dans OWID, `land_use_change_co2` (5 766 lignes) et `total_ghg` (488 lignes) peuvent etre legitimement negatifs (absorption nette de carbone). Seules les emissions fossiles negatives sont rejetees comme outliers.
4. **Annee de reference recente (2024)** : dans OWID, l'annee 2025 contient `co2` mais pas encore `total_ghg`, `methane` ni `nitrous_oxide`. L'annee `2024` est donc utilisee par defaut (`-D ghg.recent.year=2024`) pour disposer de tous les gaz.

## 3. Commandes d'execution et options pour les benchmarks (Orlane DRAGIN)

Le JAR commun `target/tp-bigdata.jar` (compile en cible Java 8 via `mvn -B package`) inclut les jobs des 3 etudiants.

### Construction du JAR

```bash
docker run --rm -v "$(pwd):/src" -v tp_m2:/root/.m2 -w /src maven:3.9-eclipse-temurin-17 mvn -B package
```

### Execution sur HDFS / YARN (dans `tp-namenode`)

```bash
# Ingestion des CSV OWID et FAOSTAT dans HDFS
docker exec tp-namenode hdfs dfs -mkdir -p /ghg/raw
docker cp sample_data/owid_co2.csv tp-namenode:/tmp/owid_co2.csv
docker cp sample_data/faostat_temperature_change.csv tp-namenode:/tmp/faostat_temperature_change.csv
docker exec tp-namenode hdfs dfs -put -f /tmp/owid_co2.csv /tmp/faostat_temperature_change.csv /ghg/raw/

# Deploiement du JAR
docker cp target/tp-bigdata.jar tp-namenode:/tmp/tp-bigdata.jar

# 1. Pretraitement OWID + FAOSTAT
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.clean.GhgClimateCleanJob \
    -D mapred.reduce.tasks=1 -D ghg.clean.combiner=true \
    /ghg/raw/owid_co2.csv /ghg/raw/faostat_temperature_change.csv /ghg/clean

# 2. Emissions par source et decennie (monde + regions)
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.ghg.GhgBySourceJob \
    -D mapred.reduce.tasks=1 -D ghg.combiner.enabled=true \
    /ghg/clean/owid_clean /ghg/by_source

# 3. Top pays emetteurs + evolution des gaz
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.ghg.GhgTopEmittersJob \
    -D mapred.reduce.tasks=1 -D ghg.combiner.enabled=true -D ghg.recent.year=2024 -D ghg.top.n=15 \
    /ghg/clean/owid_clean /ghg/top_emitters

# 4. Jointure Reduce-Side GES x anomalies de temperature + Pearson
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.ghg.GhgTempCorrelationJob \
    -D mapred.reduce.tasks=1 -D ghg.combiner.enabled=true \
    /ghg/clean/owid_clean /ghg/clean/fao_clean /ghg/correlation
```

Leviers configurables pour les benchmarks d'Orlane DRAGIN :
- Nombre de reducers : `-D mapred.reduce.tasks=1|2|4`
- Combiner : `-D ghg.clean.combiner=true|false` (nettoyage), `-D ghg.combiner.enabled=true|false` (jobs d'analyse)

## 4. Compteurs Hadoop et validation (execution reelle)

### Pretraitement (`GhgClimateCleanJob`)

| Source | Compteur | Valeur | Controle |
|---|---|---|---|
| OWID | `OWID_TOTAL_ROWS` | 56 269 | Total lignes de donnees lues |
| OWID | `OWID_SKIPPED_AGGREGATES` | 7 963 | Entites non-pays (iso_code vide) |
| OWID | `OWID_VALID_ROWS` | 48 306 | 48 306 + 7 963 = 56 269 (zero perte) |
| OWID | `OWID_MISSING_VALUES` | 42 221 | Lignes avec au moins 1 champ vide (conservees) |
| FAOSTAT | `FAO_TOTAL_ROWS` | 9 792 | Total lignes brutes lues |
| FAOSTAT | `FAO_SKIPPED_NON_TEMP` | 4 896 | Lignes Standard Deviation |
| FAOSTAT | `FAO_SKIPPED_NON_MONTHLY` | 1 440 | 4 saisons + Meteorological year |
| FAOSTAT | `FAO_SKIPPED_AGGREGATES` | 456 | Agregats regionaux + China, mainland |
| FAOSTAT | `FAO_TOTAL_CELLS` | 195 000 | 3 000 series mensuelles x 65 annees (1961-2025) |
| FAOSTAT | `FAO_MISSING_VALUES` | 22 789 | Cellules vides ignorees |
| FAOSTAT | `FAO_VALID_ROWS` | 172 211 | 172 211 + 22 789 = 195 000 (zero perte) |

### Effet mesure du Combiner et determinisme

| Job | Enregistrements avant Combiner | Apres Combiner | Reduction shuffle | Determinisme (ON vs OFF) |
|---|---|---|---|---|
| `GhgBySourceJob` | 139 844 | 1 382 | -99,01 % | Identique bit a bit |
| `GhgTopEmittersJob` (Phase 1) | 86 039 | 499 | -99,42 % | Identique bit a bit |
| `GhgTempCorrelationJob` (Phase 1) | 268 823 | 63 092 | -76,53 % | Identique bit a bit |

## 5. Principaux resultats analytiques

- **Sources dominantes par decennie** : l'usage des sols dominait dans les annees 1960, suivi par le petrole (1970s-1990s), puis le **charbon** depuis les annees 2000 (146,1 Gt sur 2010-2019), porte par la croissance industrielle asiatique.
- **Top 5 CO2 annuel (2024)** : Chine (12,40 Gt), Etats-Unis (4,91 Gt), Inde (3,18 Gt), Russie (1,79 Gt), Japon (0,97 Gt).
- **Top 5 CO2 cumule historique** : Etats-Unis (439,3 Gt), Chine (298,5 Gt), Russie (123,6 Gt), Allemagne (96,1 Gt), Royaume-Uni (80,7 Gt).
- **Top 5 CO2 par habitant (2024)** : Qatar (33,2 t/hab), Bahrein (24,5), Brunei (23,7), Koweit (22,6), Trinite-et-Tobago (21,0).
- **Correlation GES vs temperature (jointure sur 218 pays, 12 845 couples pays-annee + 65 annees mondiales 1961-2025)** :
  - Niveau mondial : `r = 0,9484` (`R2 = 0,8995`) entre CO2 cumule et anomalie de temperature FAOSTAT, `r = 0,9229` avec le CO2 annuel, `r = 0,9124` avec le total GES.
  - Rechauffement mondial terrestre mesure (`2015-2024` vs `1961-1990`) : **+1,45 deg. C** (et jusqu'a +1,92 deg. C en France et +2,05 deg. C en Allemagne, malgre la baisse de leurs emissions nationales annuelles, confirmant le role determinant du stock cumule mondial).

## 6. Visualisations generees (`viz/ghg_plots.py`)

```bash
python3 viz/ghg_plots.py --input output/ghg_climate --output report/ghg_climate/figures
```

Sorties dans `report/ghg_climate/figures/` :
- `01_emissions_par_source_aire_empilee.png`
- `02_emissions_par_source_regions_decennies.png`
- `03_top10_emetteurs_total_vs_habitant.png`
- `04_evolution_gaz_co2_ch4_n2o.png`
- `05_correlation_ges_temperature_mondiale.png`
- `06_anomalies_temperature_top_pays.png`
- Tableaux CSV : `sources_mondiales_par_decennie.csv`, `sources_regionales_par_decennie.csv`, `top15_emetteurs.csv`, `evolution_gaz_annuelle.csv`, `correlations_ges_temperature.csv`.
