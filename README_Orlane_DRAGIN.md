# Orlane DRAGIN - Infrastructure, collecte massive, prétraitement EPA & benchmarks

Journal de bord et documentation technique de la contribution d'Orlane DRAGIN (J1 à J12).
Complète le `README.md` principal (contrat TSV, guide de lancement, sources).

## Auteur

Orlane DRAGIN — Master 2 Informatique, Université des Antilles

## 1. Périmètre couvert (J1 à J12)

| Étape | Livrable | Rôle |
|---|---|---|
| J1-J2 | `docker-compose.yml` + `hadoop.env` | Cluster Hadoop mono-machine : HDFS, YARN, HistoryServer |
| J1-J2 | `scripts/fetch_full_epa.py` | Collecte EPA massive (streaming, reprise, manifeste) |
| J1-J2 | `pom.xml` | Projet Maven commun des 3 étudiants (jar « fat », cible Java 8) |
| J3-J5 | `bigdata.clean.EpaCleanJob` | Prétraitement EPA : parsing CSV, déduplication, nettoyage, Counters |
| J6-J7 | `scripts/benchmark.sh` | Harnais de benchmarks (volume × Combiner × reducers) |
| J8 | `scripts/benchmark.sh air` | Intégration de la chaîne qualité de l'air (Matthias COUDOUX) sur le corpus complet |
| J8 | `scripts/benchmark.sh ghg` (Mathieu PHOULCHAND) | Validation d'intégration du pipeline GES & climat |
| J8 | `report/epa_pipeline/` | Rapport, figures et CSV de mesures |
| J11-J12 | Rapport Orlane DRAGIN | Architecture, collecte/prétraitement (compteurs), évaluation des performances |

## 2. Environnement et architecture Hadoop

| Service (conteneur) | Rôle | Web UI (hôte) |
|---|---|---|
| NameNode `tp-namenode` | métadonnées HDFS | http://localhost:9870 |
| DataNode `tp-datanode` | blocs HDFS (volume persistant) | http://localhost:9864 |
| ResourceManager | ordonnancement YARN | http://localhost:8088 |
| NodeManager | exécution des conteneurs de tâches | http://localhost:8042 |
| HistoryServer | journaux des jobs terminés | http://localhost:8188 |

- Images `bde2020/hadoop-*:2.0.0-hadoop3.2.1-java8` ; `fs.defaultFS=hdfs://namenode:9000`, réplication 1, YARN 4 Go / 2 vcores.
- Deux réglages non triviaux (documentés dans `hadoop.env`) : `CLUSTER_NAME` (formatage initial du NameNode) et `HADOOP_MAPRED_HOME=/opt/hadoop-3.2.1` dans les conteneurs YARN (sinon `MRAppMaster` introuvable).
- Montage `./data:/mnt/data:ro` sur le NameNode : ingestion HDFS sans copie intermédiaire.

## 3. Collecte massive (`scripts/fetch_full_epa.py`)

100 % bibliothèque standard Python : téléchargement en streaming (blocs de 1 Mo), 3 tentatives avec backoff, détection des 404, **reprise** (un CSV déjà présent est ignoré), extraction atomique (`.part` puis renommage) et manifeste `MANIFEST.tsv` (octets zip/csv, lignes).

| Polluant | Années | Fichiers | CSV | Lignes |
|---|---|---|---|---|
| Ozone (44201) | 2018–2025 | 8 | 1 035 Mo | 3 129 555 |
| PM2.5 (88101) | 2018–2025 | 8 | 2 125 Mo | 5 915 732 |
| NO2 (42602) | 2018–2025 | 8 | 423 Mo | 1 249 887 |
| CO (42101) | 2018–2025 | 8 | 473 Mo | 1 365 114 |
| **Total daily** | 2018–2025 | **32** | **≈ 4,25 Go** | **11 660 288** |

(+ CO horaire 2023 : 454 Mo — échelon de volume supplémentaire.) Ratio réel de décompression des zips EPA : **×30 à ×35**.

## 4. Prétraitement — `EpaCleanJob`

**Difficultés traitées** :

1. CSV quoté (virgules dans les champs) → parsing `commons-csv`, colonnes repérées **par leur nom** (en-tête relu au début du fichier par chaque split : les ordres varient selon les années) ;
2. multiplicité des observations : 2 standards (`1-HOUR` / `8-HR`) par clé composite + révisions successives → **28,5 % de doublons** ;
3. valeurs manquantes, négatives, aberrantes (AQI hors [0 ; 500], coordonnées hors globe).

Clé de déduplication (sujet) : `State Code | County Code | Site Num | POC | Parameter Code | Date Local`.
Résolution **déterministe** (indépendante de l'ordre du shuffle) : AQI renseigné > révision la plus récente > ligne minimale.

| Compteur | Valeur (corpus complet) | Part |
|---|---|---|
| `TOTAL_ROWS` | 11 660 256 | 100 % (= 11 660 288 − 32 en-têtes) |
| `VALID_ROWS` | **8 293 256** | 71,1 % |
| `DUPLICATES` | 3 322 752 | 28,5 % |
| `OUTLIERS` | 44 248 | 0,38 % |
| `MISSING_VALUES` (avant dédup., non exclusif) | 3 379 089 | 29,0 % |

Bilan exact : VALID + DOUBLONS + ABERRANTS = TOTAL (zéro ligne perdue). Sortie : 571 Mo de TSV (×7,4 de réduction) en 227 s. Les fichiers horaires sont sautés (`SKIPPED_HOURLY_ROWS` = 1 855 080 : ni AQI ni maximum journalier).

## 5. Commandes principales

La procédure complète de bout en bout est dans le `README.md` principal (**« Guide de lancement »**). Spécifiques à Orlane DRAGIN :

```bash
python scripts/fetch_full_epa.py --dry-run --freq daily --years 2018-2025   # plan + tailles (HEAD)
python scripts/fetch_full_epa.py --freq daily --years 2018-2025             # corpus (reprisable)
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.clean.EpaCleanJob /epa/raw /epa/epa_clean
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.clean.EpaCleanJob \
    -D mapred.reduce.tasks=4 -D epa.clean.combiner=true /epa/raw /epa/out_r4c
```

Leviers benchmark : `-D mapred.reduce.tasks=1|2|4` et `-D epa.clean.combiner=true|false`.

## 6. Harnais de benchmarks et résultats (J6-J7 / J8)

`scripts/benchmark.sh` balaie la matrice **volume** (`v200` ≈ 179 Mo, `v1g` ≈ 1,05 Go, `v4g` = 4,25 Go) **× Combiner** (off/on) **× reducers** (1/2/4) et mesure par exécution : durée murale, compteurs de prétraitement, octets lus/écrits, temps CPU, pics mémoire map/reduce, agrégats YARN (`MB-seconds`, `vcore-seconds`). CSV horodaté déposé dans `/epa/bench/`. Le harnais est polyvalent : `benchmark.sh epa` (cette matrice, mode par défaut), `benchmark.sh air` (chaîne de Matthias COUDOUX), `benchmark.sh ghg` (chaîne de Mathieu PHOULCHAND), `benchmark.sh air-local` et `benchmark.sh air-bench-local` (workflow local de Matthias COUDOUX).

**Matrice complète : 18 exécutions, 0 échec, compteurs strictement identiques partout (déterminisme).**

| Échelon | Réduc. | Combiner | Durée (s) | CPU (s) | YARN MB-s | YARN vcore-s | Pic mem. reduce (Go) |
|---|---|---|---|---|---|---|---|
| v200 (0,19 Go) | 1 | off | 27 | 17,2 | 72 323 | 41 | 0,38 |
| v200 | 1 | on | 27 | 16,9 | 71 741 | 40 | 0,34 |
| v200 | 2 | off | 28 | 18,9 | 85 022 | 45 | 0,35 |
| v200 | 2 | on | 28 | 18,7 | 81 826 | 44 | 0,29 |
| v200 | 4 | off | 33 | 22,0 | 105 967 | 55 | 0,28 |
| v200 | 4 | on | 35 | 22,4 | 109 413 | 59 | 0,27 |
| v1g (1,08 Go) | 1 | off | 76 | 104,0 | 266 104 | 166 | 1,09 |
| v1g | 1 | on | 72 | 102,8 | 249 805 | 157 | 0,91 |
| v1g | 2 | off | 80 | 96,8 | 275 776 | 169 | 0,85 |
| v1g | 2 | on | 80 | 109,7 | 278 109 | 170 | 0,72 |
| v1g | 4 | off | 84 | 102,7 | 292 405 | 174 | 0,66 |
| v1g | 4 | on | 86 | 114,0 | 303 201 | 181 | 0,55 |
| v4g (4,25 Go) | 1 | off | 211 | 322,0 | 788 221 | 495 | 1,54 |
| v4g | 1 | on | 195 | 318,8 | 717 240 | 462 | 1,30 |
| v4g | 2 | off | 207 | 324,9 | 765 732 | 489 | 1,43 |
| v4g | 2 | on | 205 | 328,3 | 750 930 | 481 | 1,07 |
| v4g | 4 | off | 220 | 319,8 | 831 420 | 521 | 0,93 |
| v4g | 4 | on | 210 | 331,9 | 789 281 | 498 | 0,91 |

**Effet du Combiner sur le shuffle (v1g, 1 reducer)** : enregistrements pré-shuffle 2 997 162 → 2 323 252 (−22,5 %) ; octets de shuffle 343,1 Mo → 266,9 Mo (−22 %).

**Lectures** :

1. **Volume** : débit croissant avec le volume (7,1 → 20,2 Mo/s) — amortissement des coûts fixes (YARN, JVM ≈ 20-25 s) ; croissance de durée sous-linéaire.
2. **Combiner** : durée −5 à −8 %, shuffle −22 %, MB-seconds YARN −6 à −9 %, pic mémoire reduce −15 à −17 % — la clé composite est déjà très sélective, le Combiner fusionne surtout les doublons « standards » localement.
3. **Reducers** : sur mono-nœud, 1 reducer est le plus rapide (pas de parallélisme physique ajouté, tri/shuffle multipliés) — à réévaluer sur multi-nœuds.

## 7. Intégration des jobs d'analyse (J8)

**Chaîne qualité de l'air (Matthias COUDOUX) — `scripts/benchmark.sh air`** : sur `/epa/epa_clean_full` (571 Mo, 8 293 256 observations) — `AirQualityByZoneJob` 43 s (14 538 zones-années) → `AirQualityTopZonesJob` 20 s ; `AirQualityDailyJob` 72 s (412 Mo) → `AirQualityTemporalJob` 46 s ; total 181 s, 0 échec. Continuité : `TOTAL_ROWS` aval = 8 293 256 = `VALID_ROWS` du prétraitement (zéro perte). Rejets en aval : 40 897 (0,49 % — lignes sans AQI) ; AQI > 100 : 58 524 observations ; AQI > 150 : 11 127 ; jours-zones agrégés : 4 550 019. Piège documenté : `TemporalJob` attend une **date** (se chaîne sur `DailyJob`), pas sur `ByZoneJob`.

**Chaîne GES & climat (Mathieu PHOULCHAND) — `scripts/benchmark.sh ghg`** : données OWID + FAOSTAT ingérées dans `/ghg/raw`, pipeline complet exécuté (prétraitement `GhgClimateCleanJob`, `GhgBySourceJob`, `GhgTopEmittersJob`, `GhgTempCorrelationJob`) — **155 s pour les 4 jobs, `RC=0`**, compteurs identiques à ceux du journal de Mathieu PHOULCHAND (OWID : 56 269 lues / 48 306 valides ; FAOSTAT : 172 211 lignes mensuelles valides).

## 8. Rapport (J11-J12)

`report/epa_pipeline/rapport_Orlane_DRAGIN.md` - architecture, collecte, prétraitement, intégration, évaluation des performances ; figures générées par `report/epa_pipeline/generer_figures.py` à partir des CSV de mesures (`figures/*.csv`).

## 9. Anomalies rencontrées et corrigées (matière pour le rapport)

1. `CLUSTER_NAME` requis par l'image du NameNode, sinon sortie immédiate au premier démarrage.
2. Adresses YARN explicites dans `hadoop.env`, sinon le NodeManager ne s'enregistre jamais (liaison `0.0.0.0`).
3. `FileInputFormat` applique le `PathFilter` au répertoire racine lui-même (via `globStatus`) : un filtre « *.csv » pur rejetait `/epa/raw` → accepter les répertoires.
4. `HADOOP_MAPRED_HOME` manquant dans les conteneurs YARN → `MRAppMaster` introuvable.
5. Combiner et préfixe de priorité : le Combiner doit **réémettre la valeur préfixée** (sinon le Reducer réinterprète le TSV et tronque `date`/`pollutant`) — corrigé puis prouvé par MD5 identiques.

---
*Journal Orlane DRAGIN — les commandes de tests de bout en bout sont dans le `README.md` principal (« Guide de lancement »).*
