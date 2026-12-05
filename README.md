# TP Big Data — Analyse de Données d'Environnement avec Hadoop MapReduce

Projet M2 Informatique (Sujet 2) : analyse de données environnementales avec Hadoop MapReduce — qualité de l'air, émissions de gaz à effet de serre, tendances environnementales.

**Livrables (05/12/2026)** : rapport + codes sources.

## Sources de données (sans clé API — URLs vérifiées le 23/11/2026)

| Axe | Source | Volume | Notes |
|---|---|---|---|
| Qualité de l'air | [EPA AQS AirData](https://aqs.epa.gov/aqsweb/airdata/download_files.html) | ~4,5 MB/an (quotidien) à ~70 MB/an (horaire) par polluant | Zips pré-générés par polluant × année, HTTP direct sans compte. Polluants : ozone (`44201`), PM2.5 (`88101`), NO2 (`42602`), CO (`42101`). Volume scalable de 100 Mo à 5–10 Go en cumulant années × polluants |
| Émissions GES & sources | [Our World in Data — CO2 & GHG](https://github.com/owid/co2-data) | 4,2 MB | CSV long format : pays × année depuis 1751 — CO2, CH4, N2O, GES totaux, **détail par source** (charbon, pétrole, gaz, ciment, torchage, usage des sols) + contribution au réchauffement |
| Climat (volet « OMM » du sujet) | [FAOSTAT bulk — Temperature change](https://bulks-faostat.fao.org/production/Environment_Temperature_change_E_All_Data.zip) | 1,6 MB | Variation de température mensuelle par pays, 1961→2025, °C vs moyenne 1951–1980 |
| (secours météo) | [Météo-France — Archive Synop OMM](https://www.data.gouv.fr/datasets/archive-synop-omm) / NOAA GHCN-Daily | 35–117 MB csv.gz | La WMO ne distribue pas de données directement ; le sujet cite l'OMM → passer par ces canaux nationaux |

## Données d'exemple (mini-échantillon pour développer les jobs)

`scripts/fetch_sample_data.py` (100 % bibliothèque standard, zéro dépendance) télécharge et découpe 3 échantillons dans `sample_data/` (ignoré par git, régénérable à volonté) :

```bash
python3 scripts/fetch_sample_data.py            # --out pour changer le dossier
```

Sortie (testée le 23/11/2026) :

| Fichier | Contenu | Taille |
|---|---|---|
| `epa_ozone_daily_2023_sample.csv` | 139 657 lignes sur 388 607 (6 États : California, Colorado, Florida, New York, Ohio, Texas) | 43 MB |
| `owid_co2.csv` | 56 269 lignes (pays × années) : `iso_code, country, year, population, gdp, co2, co2_per_capita, total_ghg, methane, nitrous_oxide, coal_co2, oil_co2, gas_co2, cement_co2, flaring_co2, land_use_change_co2, temperature_change_from_ghg` | 4,3 MB |
| `faostat_temperature_change.csv` | CSV FAOSTAT brut : 1 ligne par (pays × mois), années en colonnes `Y1961…Y2025` + colonnes de flag | 9,6 MB |

Colonnes utiles d'EPA (`daily_44201`, testé) : `Date Local` (ISO `AAAA-MM-JJ`), `Arithmetic Mean` (moyenne du jour), `1st Max Value` / `1st Max Hour`, `AQI`, `Latitude` / `Longitude`, `State Name`, `County Name`, `City Name`, `Units of Measure` (ppm pour l'ozone). Une ligne = 1 site × 1 jour.

## Points de prétraitement (exigés par le sujet)

- **EPA** : doublons (`State Code` + `County Code` + `Site Num` + `POC` + `Parameter Code` + `Date Local`), valeurs manquantes/négatives/aberrantes, normalisation des colonnes utiles
- **OWID** : entités non-pays (`World`, `EU27`, continents…) identifiables par `iso_code` vide (ou `OWID_*`) → filtrer selon l'analyse ; valeurs numériques vides
- **FAOSTAT** : format large (années en colonnes `Y1961…Y2025`) à dépivoter en format long `(country, year, month, temp_change)` en ignorant les colonnes de flag `Y…F` ; garder `Element == "Temperature change"`
- Chiffrer chaque règle de nettoyage avec des **Counters** Hadoop (lignes lues / conservées / doublons / invalides)

## Contrat de format (pour coder en parallèle dès le Jour 2)

Pour éviter que tout le monde s'attende, les jobs d'analyse lisent un format TSV propre fixé dès le départ (séparateur `\t`, sans guillemets, sans en-tête) :

- **Sortie propre EPA (`epa_clean/`)** :
  `date\tpollutant\tstate\tcounty\tlat\tlon\tmean_val\tmax_val\taqi`
- **Sortie propre OWID (`owid_clean/`)** :
  `iso_code\tcountry\tyear\tco2\tco2_per_capita\ttotal_ghg\tmethane\tnitrous_oxide\tcoal\toil\tgas\tcement\tflaring\tluc\ttemp_from_ghg`
- **Sortie propre FAOSTAT (`fao_clean/`)** :
  `country\tyear\tmonth\ttemp_change`

## Organisation & Plan d'action par étudiant (23/11 → 05/12/2026)

**Choix d'infrastructure** : **pas de cluster entre les 3 PC**. Chacun développe et teste ses jobs MapReduce en local (Hadoop pseudo-distribué ou même `docker-compose` Hadoop mono-machine). Les benchmarks de performances finaux sont exécutés sur **une seule machine de référence** (environnement homogène et reproductible) sur des volumes croissants.

### Étape 0 — Jour 1 (2h ensemble, obligatoire)
1. Partager le même setup Hadoop local (`docker-compose.yml` ou installation Hadoop 3.x + Java 11/17 + Maven).
2. Chacun lance `python3 scripts/fetch_sample_data.py` pour avoir `sample_data/`.
3. Valider le contrat de format TSV ci-dessus et créer la structure de dossiers sur Git.

---

### Étudiant 1 — Infra, Collecte massive, Prétraitement EPA & Benchmarks
*Responsable de la crédibilité « Big Data » (volume, nettoyage chiffré, mesure de performances).*

- [ ] **J1–J2 — Environnement & Collecte complète**
  - Mettre en place le `docker-compose.yml` Hadoop/HDFS (ou script d'install) et le `pom.xml` Maven commun.
  - Écrire `scripts/fetch_full_epa.py` pour télécharger plusieurs années × plusieurs polluants EPA (quotidiens + horaires : Ozone `44201`, PM2.5 `88101`, NO2 `42602`, CO `42101`) afin d'atteindre **3 à 6 Go décompressés** pour les runs de benchmark.
- [ ] **J3–J5 — Job MapReduce #1 : Prétraitement EPA (`EpaCleanJob`)**
  - Lire les CSV bruts EPA, gérer le parsing CSV (virgules entre guillemets), supprimer doublons (clé composite `site+poc+param+date`), filtrer valeurs manquantes/négatives/aberrantes.
  - Écrire au format `epa_clean/` défini dans le contrat.
  - Ajouter des **Counters Hadoop** (`TOTAL_ROWS`, `VALID_ROWS`, `DUPLICATES`, `MISSING_VALUES`, `OUTLIERS`) pour le rapport.
- [ ] **J6–J7 — Harnais de Benchmarks (`scripts/benchmark.sh`)**
  - Mesurer temps d'exécution, CPU/RAM et métriques YARN en faisant varier :
    1. **Volume de données** : 200 Mo → 1 Go → 4+ Go
    2. **Avec vs sans `Combiner`**
    3. **Nombre de `Reducers`** : 1, 2, 4
  - Tester le script d'abord sur `EpaCleanJob`.
- [ ] **J8–J10 — Intégration & Campagne de benchmarks officielle**
  - Faire tourner `EpaCleanJob` sur le gros volume complet dans HDFS.
  - Lancer les JARs des Étudiants 2 et 3 sur la machine de référence et récolter tous les tableaux/courbes de perf.
- [ ] **J11–J12 — Rédaction (sa partie du rapport)**
  - Architecture Hadoop/HDFS, pipeline de collecte/prétraitement (tableau des Counters), section complète *Évaluation des performances*.

---

### Étudiant 2 — Axe Qualité de l'Air (EPA) : Jobs MapReduce & Cartographie
*100 % autonome dès J2 sur `sample_data/epa_ozone_daily_2023_sample.csv` (en appliquant le contrat TSV).*

- [ ] **J2 — Mini-script de pré-test local**
  - Générer un petit `epa_clean` local depuis `sample_data/` pour ne pas attendre la fin du job de l'Étudiant 1.
- [ ] **J3–J5 — Jobs MapReduce Qualité de l'Air (Java + `Combiner`)**
  - **`AirQualityByZoneJob`** : par `(State, County, Pollutant, Year)` → moyenne, max, nombre de jours de dépassement de seuil (ex. AQI > 100 = *Unhealthy for Sensitive Groups*, AQI > 150 = *Unhealthy*) + coordonnées moyennes `(lat, lon)`.
  - **`AirQualityTopZonesJob`** : classement Top-N des zones où la qualité de l'air est la plus préoccupante (moyenne AQI, nb de pics, tendance saisonnière mois par mois).
- [ ] **J6–J7 — Visualisations & Cartes (`viz/air_quality_plots.py`)**
  - **Carte géographique** (Plotly / Folium) des États et stations critiques à partir des `(lat, lon)` sortis par MapReduce.
  - Graphiques : Top 15 comtés/États les plus pollués, saisonnalité (pics d'ozone en été vs PM2.5 en hiver), évolution pluriannuelle.
- [ ] **J8–J10 — Intégration**
  - Brancher ses JARs sur les sorties `epa_clean/` multi-années générées par l'Étudiant 1 et regénérer les cartes/graphiques finaux.
- [ ] **J11–J12 — Rédaction (sa partie du rapport)**
  - Méthodologie MapReduce (schéma Map/Combine/Reduce), analyse des zones critiques, interprétation des cartes et graphiques.

---

### Étudiant 3 — Axe Émissions de GES & Climat (OWID + FAOSTAT) + Coordination Rapport
*100 % indépendant sur d'autres datasets dès le Jour 2 — zéro blocage avec les Étudiants 1 et 2.*

- [ ] **J2–J3 — Job MapReduce #1 : Prétraitement OWID + FAOSTAT (`GhgClimateCleanJob`)**
  - Nettoyer `owid_co2.csv` (filtrer entités agrégées sans `iso_code`, gérer valeurs vides, compteurs Hadoop) → `owid_clean/`.
  - Dépivoter `faostat_temperature_change.csv` (colonnes `Y1961…Y2025` → format long `fao_clean/`, ignorer flags `Y…F`).
- [ ] **J4–J6 — Jobs MapReduce GES & Climat (Java)**
  - **`GhgBySourceJob`** : agréger les émissions mondiales et régionales par **source** (`coal`, `oil`, `gas`, `cement`, `flaring`, `land_use_change`) et par décennie → identifier les principales sources d'émissions.
  - **`GhgTopEmittersJob`** : Top pays émetteurs (total cumulé, annuel récent, par habitant) + évolution des gaz (`CO2`, `CH4`, `N2O`).
  - **`GhgTempCorrelationJob`** : jointure MapReduce sur `(country, year)` entre émissions GES (`owid_clean`) et anomalie de température (`fao_clean`) pour mesurer le lien GES ↔ réchauffement.
- [ ] **J7 — Visualisations GES & Climat (`viz/ghg_plots.py`)**
  - Aire empilée des sources d'émissions (1960→2024), Top 10 émetteurs (total vs par habitant), courbe anomalies de température FAOSTAT vs émissions GES cumulées.
- [ ] **J8–J10 — Squelette du rapport & Intégration**
  - Préparer la trame du rapport (LaTeX / Markdown / Word : intro, présentation des sources, mise en forme globale) et intégrer les premiers résultats GES/Climat.
  - Fournir ses JARs à l'Étudiant 1 pour les benchmarks.
- [ ] **J11–J12 — Rédaction & Livraison finale**
  - Rédiger la section *Émissions de GES & Climat*, la synthèse croisée / conclusion, relecture finale et packaging des livrables (rapport PDF + codes sources propres) avant le **05/12/2026**.

---

## Arborescence cible du dépôt

```
tp_trinome_big_data/
├── docker-compose.yml              # Hadoop local mono-machine (Étudiant 1)
├── pom.xml                         # Projet Java Maven commun (Étudiant 1)
├── scripts/
│   ├── fetch_sample_data.py        # Mini-échantillon (déjà prêt)
│   ├── fetch_full_epa.py           # Collecte gros volume EPA (Étudiant 1)
│   └── benchmark.sh                # Campagne de perf (Étudiant 1)
├── src/main/java/bigdata/
│   ├── clean/                      # EpaCleanJob (E1), GhgClimateCleanJob (E3)
│   ├── air/                        # AirQualityByZoneJob, AirQualityTopZonesJob (E2)
│   └── ghg/                        # GhgBySourceJob, GhgTopEmittersJob, GhgTempCorrelationJob (E3)
├── viz/                            # Scripts Python graphiques & cartes (E2, E3)
├── report/                         # Sources du rapport + figures
├── sample_data/                    # Local uniquement (ignoré par git)
└── README.md
```

## Contenu actuel

- `Sujet 2 - Analyse de Données d'Environnement avec Hadoop MapReduce.pdf` — énoncé du projet
- `docker-compose.yml` + `hadoop.env` — Hadoop/HDFS/YARN mono-machine (Étudiant 1, J1–J2)
- `pom.xml` — projet Maven commun (hadoop-client provided, commons-csv, shade) (Étudiant 1)
- `scripts/fetch_sample_data.py` — collecte des données d'exemple
- `scripts/fetch_full_epa.py` — collecte massive EPA multi-années × multi-polluants (Étudiant 1, J1–J2)
- `src/main/java/bigdata/clean/EpaCleanJob.java` — job MapReduce de prétraitement EPA + Counters (Étudiant 1, J3–J5)
- `src/main/java/bigdata/air/`, `src/main/java/bigdata/ghg/`, `viz/`, `report/` — emplacements réservés (`.gitkeep`)
- `README_Etudiant1.md` — journal de bord Étudiant 1 (audit, procédures, résultats mesurés)
- `sample_data/`, `data/` — données locales uniquement (ignorées par git)
