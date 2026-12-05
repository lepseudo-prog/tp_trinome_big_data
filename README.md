# TP Big Data — Analyse de Données d'Environnement avec Hadoop MapReduce

Projet M2 Informatique (Sujet 2) : analyse de données environnementales avec Hadoop MapReduce — qualité de l'air, émissions de gaz à effet de serre, tendances environnementales.

**Livrables (05/12/2026)** : rapport + codes sources.

## Guide de lancement — reproduire les tests de bout en bout

Tout est reproductible sur un PC standard : il faut **Docker Desktop** (Hadoop tourne entièrement dans des conteneurs) et **Python 3** (uniquement pour collecter les données). Aucune installation locale de Hadoop, Java ou Maven n'est nécessaire. Les commandes ci-dessous sont écrites pour **PowerShell (Windows)**, la machine de référence du projet ; sous Linux/Mac remplacer `${PWD}` par `$(pwd)`.

### Étape 1 — Démarrer le cluster Hadoop

1. Lancer **Docker Desktop**.
2. À la racine du dépôt :
   ```bash
   docker compose up -d
   ```
3. Le premier démarrage télécharge ~2 Go d'images et formate HDFS (~30 s après le pull). Vérifier :
   ```bash
   docker compose ps        # 5 conteneurs "healthy" : namenode, datanode, resourcemanager, nodemanager, historyserver
   ```
4. Interfaces web : NameNode http://localhost:9870 · ResourceManager http://localhost:8088 · HistoryServer http://localhost:8188

### Étape 2 — Collecter les données (2 options)

**Option A — échantillon (~60 Mo)**, suffit pour valider tout le pipeline :
```bash
python scripts/fetch_sample_data.py          # -> sample_data/ (EPA 6 États + OWID + FAOSTAT)
```
**Option B — corpus de benchmark (~4,3 Go décompressés / ~200 Mo téléchargés)** :
```bash
python scripts/fetch_full_epa.py --freq daily --years 2018-2025    # -> data/raw/epa/ (32 CSV)
```
`--dry-run` liste le plan de téléchargement.

### Étape 3 — Construire le jar

```bash
docker run --rm -v "${PWD}:/src" -v tp_m2:/root/.m2 -w //src maven:3.9-eclipse-temurin-17 mvn -B package
```
Produit `target/tp-bigdata.jar` (jar « fat » incluant commons-csv). Le volume `tp_m2` conserve le cache Maven : premier build ≈ 2 min, suivants ≈ 10 s. (Variante : Maven installé localement → `mvn package`.)

### Étape 4 — Ingérer les données dans HDFS

Le compose monte `data/` en lecture seule dans le conteneur NameNode (`/mnt/data`) :
```bash
docker exec tp-namenode hdfs dfs -mkdir -p /epa/raw
docker exec tp-namenode bash -c "hdfs dfs -put -f /mnt/data/raw/epa/daily_*.csv /epa/raw/"
docker exec tp-namenode hdfs dfs -count /epa/raw          # attendu : 32 fichiers, ~4,25 Go
```
(Pour l'option A seulement, remplacer le chemin par le CSV d'échantillon copié via `docker cp`.)

### Étape 5 — Lancer le job de prétraitement `EpaCleanJob`

```bash
docker cp target/tp-bigdata.jar tp-namenode:/tmp/tp-bigdata.jar
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.clean.EpaCleanJob /epa/raw /epa/epa_clean
```
À la fin de l'exécution s'affichent les **compteurs** (`TOTAL_ROWS`, `VALID_ROWS`, `DUPLICATES`, `MISSING_VALUES`, `OUTLIERS`…) et la sortie est écrite en TSV conforme au contrat (`date, pollutant, state, county, lat, lon, mean_val, max_val, aqi`).

Vérifier le résultat :
```bash
docker exec tp-namenode hdfs dfs -cat /epa/epa_clean/part-r-00000 | head
```

Variantes (leviers de benchmark) :
```bash
# 4 reducers
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.clean.EpaCleanJob -D mapred.reduce.tasks=4 /epa/raw /epa/out_r4
# avec Combiner
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.clean.EpaCleanJob -D epa.clean.combiner=true /epa/raw /epa/out_comb
```

### Étape 6 — Chaîne qualité de l'air (jobs de l'Étudiant 2)

Le jar unique embarque aussi les jobs d'analyse d'Étudiant 2. Deux chaînes partent de la sortie du prétraitement :

```bash
# chaîne complète automatisée (4 jobs chronométrés + CSV de résultats déposé dans HDFS)
docker cp scripts/air_integration.sh tp-namenode:/tmp/air_integration.sh
docker exec -e ENTREE=/epa/epa_clean tp-namenode bash /tmp/air_integration.sh

# ou job par job (deux chaînes possibles) :
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.air.AirQualityByZoneJob /epa/epa_clean /epa/air/zone
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.air.AirQualityTopZonesJob /epa/air/zone /epa/air/top -D air.top.n=15
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.air.AirQualityDailyJob /epa/epa_clean /epa/air/daily
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.air.AirQualityTemporalJob /epa/air/daily /epa/air/temporal
```

Chaînes attendues : `ByZone → TopZones` et `Daily → Temporal` (le job Temporal attend une **date** en 4ᵉ colonne, pas une année). Les visualisations correspondantes sont dans `report/air_quality/` (Étudiant 2).

### Étape 7 — Campagne de benchmarks

```bash
docker cp scripts/benchmark.sh tp-namenode:/tmp/benchmark.sh
docker exec tp-namenode bash /tmp/benchmark.sh --echelons v200,v1g,v4g --reducers 1,2,4 --combiner both
```
Le harnais balaie la matrice (volume × Combiner × reducers) et sort un CSV de résultats (durée, compteurs, CPU, mémoire, agrégats YARN), déposé dans `HDFS:/epa/bench/resultats_bench_<horodatage>.csv`. Mesures de référence obtenues : `README_Etudiant1.md` §8.

### Étape 8 — Arrêter / réinitialiser

```bash
docker compose down        # arrête tout ; les données HDFS (volumes) sont conservées
docker compose down -v     # arrête et efface TOUT, données HDFS incluses
```

### Dépannage rapide

| Symptôme | Solution |
|---|---|
| Job refusé : « output directory already exists » | changer le nom de sortie|
| `/tmp/tp-bigdata.jar` introuvable dans le conteneur | `/tmp` est effacé à chaque recréation de conteneurs : refaire le `docker cp` de l'étape 5 |
| Compteurs absents de la sortie | relancer sans `tail` : la fin du flux client contient la table des compteurs |

Journal détaillé (audit, choix techniques, résultats mesurés, anomalies corrigées) : `README_Etudiant1.md`.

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

- [x] **J1–J2 — Environnement & Collecte complète**
  - Mettre en place le `docker-compose.yml` Hadoop/HDFS (ou script d'install) et le `pom.xml` Maven commun.
  - Écrire `scripts/fetch_full_epa.py` pour télécharger plusieurs années × plusieurs polluants EPA (quotidiens + horaires : Ozone `44201`, PM2.5 `88101`, NO2 `42602`, CO `42101`) afin d'atteindre **3 à 6 Go décompressés** pour les runs de benchmark.
- [x] **J3–J5 — Job MapReduce #1 : Prétraitement EPA (`EpaCleanJob`)**
  - Lire les CSV bruts EPA, gérer le parsing CSV (virgules entre guillemets), supprimer doublons (clé composite `site+poc+param+date`), filtrer valeurs manquantes/négatives/aberrantes.
  - Écrire au format `epa_clean/` défini dans le contrat.
  - Ajouter des **Counters Hadoop** (`TOTAL_ROWS`, `VALID_ROWS`, `DUPLICATES`, `MISSING_VALUES`, `OUTLIERS`) pour le rapport.
- [x] **J6–J7 — Harnais de Benchmarks (`scripts/benchmark.sh`)**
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

- [x] **J2 — Mini-script de pré-test local**
  - Générer un petit `epa_clean` local depuis `sample_data/` pour ne pas attendre la fin du job de l'Étudiant 1.
- [x] **J3–J5 — Jobs MapReduce Qualité de l'Air (Java + `Combiner`)**
  - **`AirQualityByZoneJob`** : par `(State, County, Pollutant, Year)` → moyenne, max, nombre de jours de dépassement de seuil (ex. AQI > 100 = *Unhealthy for Sensitive Groups*, AQI > 150 = *Unhealthy*) + coordonnées moyennes `(lat, lon)`.
  - **`AirQualityTopZonesJob`** : classement Top-N des zones où la qualité de l'air est la plus préoccupante (moyenne AQI, nb de pics, tendance saisonnière mois par mois).
- [x] **J6–J7 — Visualisations & Cartes (`viz/air_quality_plots.py`)**
  - **Carte géographique** (Plotly / Folium) des États et stations critiques à partir des `(lat, lon)` sortis par MapReduce.
  - Graphiques : Top 15 comtés/États les plus pollués, saisonnalité (pics d'ozone en été vs PM2.5 en hiver), évolution pluriannuelle.
- [x] **J8–J10 — Intégration**
  - Brancher ses JARs sur les sorties `epa_clean/` multi-années générées par l'Étudiant 1 et regénérer les cartes/graphiques finaux.
- [x] **J11–J12 — Rédaction (sa partie du rapport)**
  - Méthodologie MapReduce (schéma Map/Combine/Reduce), analyse des zones critiques, interprétation des cartes et graphiques.

---

### Étudiant 3 — Axe Émissions de GES & Climat (OWID + FAOSTAT) + Coordination Rapport
*100 % indépendant sur d'autres datasets dès le Jour 2 — zéro blocage avec les Étudiants 1 et 2.*

- [x] **J2–J3 — Job MapReduce #1 : Prétraitement OWID + FAOSTAT (`GhgClimateCleanJob`)**
  - Nettoyer `owid_co2.csv` (filtrer entités agrégées sans `iso_code`, gérer valeurs vides, compteurs Hadoop) → `owid_clean/`.
  - Dépivoter `faostat_temperature_change.csv` (colonnes `Y1961…Y2025` → format long `fao_clean/`, ignorer flags `Y…F`).
- [x] **J4–J6 — Jobs MapReduce GES & Climat (Java)**
  - **`GhgBySourceJob`** : agréger les émissions mondiales et régionales par **source** (`coal`, `oil`, `gas`, `cement`, `flaring`, `land_use_change`) et par décennie → identifier les principales sources d'émissions.
  - **`GhgTopEmittersJob`** : Top pays émetteurs (total cumulé, annuel récent, par habitant) + évolution des gaz (`CO2`, `CH4`, `N2O`).
  - **`GhgTempCorrelationJob`** : jointure MapReduce sur `(country, year)` entre émissions GES (`owid_clean`) et anomalie de température (`fao_clean`) pour mesurer le lien GES ↔ réchauffement.
- [x] **J7 — Visualisations GES & Climat (`viz/ghg_plots.py`)**
  - Aire empilée des sources d'émissions (1960→2024), Top 10 émetteurs (total vs par habitant), courbe anomalies de température FAOSTAT vs émissions GES cumulées.
- [x] **J8–J10 — Squelette du rapport & Intégration**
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
- `scripts/benchmark.sh` — harnais de benchmarks (Étudiant 1)
- `scripts/air_integration.sh` — chaîne d'intégration des jobs qualité de l'air (Étudiant 1, J8)
- `src/main/java/bigdata/clean/EpaCleanJob.java` — job MapReduce de prétraitement EPA + Counters (Étudiant 1, J3–J5)
- `src/main/java/bigdata/air/` — jobs d'analyse qualité de l'air (Étudiant 2)
- `report/epa_pipeline/` — rapport Étudiant 1 + figures et CSV de benchmarks
- `report/air_quality/` — rapport et figures d'Étudiant 2
- `README_Etudiant1.md`, `README_Etudiant2.md` — journaux de bord par étudiant
- `sample_data/`, `data/` — données locales uniquement (ignorées par git)
