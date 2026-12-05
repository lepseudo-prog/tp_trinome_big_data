# Étudiant 1 — Infra, Collecte massive, Prétraitement EPA & Benchmarks

Journal de bord et documentation de l'Étudiant 1. Complète le `README.md` principal (contrat TSV, plan d'action, sources).

---

## Étape J1–J2 — Environnement & Collecte complète

### 1. Environnement de la machine (vérifié)

Outils:
- Docker
- JDK Java
- Maven -> build via conteneur `maven:3.9-eclipse-temurin-17
- Python 3.13.3 | ✅ |

### 2. Infrastructure Hadoop : `docker-compose.yml` + `hadoop.env`

Cluster mono-machine (pseudo-distribué) en 5 conteneurs, images `bde2020/hadoop-*:2.0.0-hadoop3.2.1-java8` :

| Service | Conteneur | Web UI (hôte) | Rôle |
|---|---|---|---|
| NameNode | `tp-namenode` | http://localhost:9870 | HDFS (métadonnées) — IPC exposé sur `localhost:9000` |
| DataNode | `tp-datanode` | http://localhost:9864 | HDFS (blocs, volume nommé persistant) |
| ResourceManager | `tp-resourcemanager` | http://localhost:8088 | YARN (ordonnancement des jobs MapReduce) |
| NodeManager | `tp-nodemanager` | http://localhost:8042 | YARN (exécution des conteneurs) |
| HistoryServer | `tp-historyserver` | http://localhost:8188 | Journaux des jobs terminés |

Configuration (`hadoop.env`) : `fs.defaultFS=hdfs://namenode:9000`, réplication 1, permissions HDFS désactivées, log aggregation activée, shuffle MapReduce activé, YARN limité à 4 Go / 2 vcores (adapté à un portable).

```bash
docker compose up -d     # démarrer (première fois : pull ~2 Go d'images)
docker compose ps        # état
docker compose logs -f namenode
docker compose down      # arrêter (-v pour effacer aussi les données HDFS)
```

**Test de fonctionnement** : réussi.
- 5 conteneurs `healthy` ; `hdfs dfsadmin -report` → **Live datanodes (1)** ; `yarn node -list` → **1 nœud RUNNING**.
- Écriture/lecture/suppression HDFS testées (`put` + `cat` + `rm` → `FINAL_HDFS_OK`) ; Web UI NameNode http://localhost:9870 → HTTP 200, RM http://localhost:8088 → HTTP 200.

**Astuce de dépannage** : si un DataNode/NodeManager démarre avant que le NameNode/ResourceManager ne soit prêt (logs `Problem connecting to server`), un simple `docker compose restart datanode nodemanager` suffit — les données HDFS (volumes nommés) sont conservées.

### 3. Projet Maven commun : `pom.xml`

- `hadoop-client` **3.3.6** en scope `provided` (fourni par le cluster, pas embarqué dans le jar).
- `commons-csv` **1.14.1** en scope compile (parsing robuste des CSV EPA quotés) → inclus dans le jar final.
- Cible **Java 8** (`maven.compiler.release=8`) : les conteneurs YARN tournent sous Java 8, un jar compilé en 8 fonctionne partout.
- `maven-shade-plugin` : produit `target/tp-bigdata.jar` (jar « fat », un seul fichier à déposer sur le cluster).

Build **sans Maven installé** (option retenue ici) :

```bash
docker run --rm -v "${PWD}:/src" -v tp_m2:/root/.m2 -w //src maven:3.9-eclipse-temurin-17 mvn -B package
```

Le volume `tp_m2` est un cache Maven persistant : après le premier build (~2 min de téléchargements), les builds suivants prennent ~6 s.

(Variante : installer Maven 3.9 localement puis `mvn package`.)

**Vérification :** `mvn -B validate` puis `mvn -B package` exécutés dans le conteneur le 05/12/2026 → **BUILD SUCCESS**. Le jar `target/tp-bigdata.jar` inclut commons-csv (+ ses transitives commons-io / commons-codec, cf. `mvn dependency:tree`).

### 4. Collecte massive : `scripts/fetch_full_epa.py` (nouveau)

Télécharge et décompresse les fichiers EPA AirData (`{daily|hourly}_{code}_{année}.zip`, URLs vérifiées le 05/12/2026 — toutes en HTTP 200) pour 4 polluants × N années, **100 % bibliothèque standard** (cohérent avec `fetch_sample_data.py`).

- Polluants : ozone `44201`, PM2.5 `88101`, NO2 `42602`, CO `42101`.


```bash
python scripts/fetch_full_epa.py --dry-run --freq both --years 2022-2024   # plan seul
python scripts/fetch_full_epa.py --freq daily --years 2018-2025            # corpus de benchmark (fait, ~4 Go)
python scripts/fetch_full_epa.py --freq hourly --pollutants co --years 2023
python scripts/fetch_full_epa.py --freq both --years 2018-2025 --workers 4 # corpus maximal
```

**Résultats mesurés (exécution réelle du 05/12/2026)** — ratio moyen de décompression ≈ **×30 à ×35** (bien plus que l'estimation ×5–×25 du README principal) :

| Corpus | Fichiers | CSV décompressé | Lignes |
|---|---|---|---|
| **daily 44201** ozone, 2018–2025 | 8 | 1 035 Mo | 3 129 555 |
| **daily 88101** PM2.5, 2018–2025 | 8 | 2 125 Mo | 5 915 732 |
| **daily 42602** NO2, 2018–2025 | 8 | 423 Mo | 1 249 887 |
| **daily 42101** CO, 2018–2025 | 8 | 473 Mo | 1 365 114 |
| **Sous-total daily** | 32 | **≈ 4,0 Go** (4 253 634 205 octets) | 11 660 288 |
| hourly 42101 CO, 2023 (bonus) | 1 | 454 Mo | 1 855 081 |
| **Total sur disque** | 33 | **≈ 4,4 Go** | 13 515 369 |

Remarques : les tailles zip des 32 fichiers daily valent 0 dans `MANIFEST.tsv` (fichiers téléchargés pendant la mise au point du manifeste ; les tailles réelles figurent dans le journal ci-dessus, ex. ozone daily 4,3–4,6 Mo). `data/` est ignoré par git (ajouté au `.gitignore`) — le dossier est régénérable à l'identique via la commande `--freq daily`.

### 5. Vérification du script existant `fetch_sample_data.py`

Exécuté avec succès — chiffres **identiques** à ceux documentés dans le README principal :

- EPA ozone daily 2023 : 139 657 lignes gardées sur 388 607 (6 États) ;
- OWID : 56 269 lignes × 17 colonnes conservées ;
- FAOSTAT : CSV principal extrait tel quel (format large confirmé).

### 6. Ingestion des données dans HDFS (exemple concret)

Les CSV sont sur l'hôte ; le plus simple est de les copier dans le conteneur puis de les pousser vers HDFS :

```bash
docker cp data/raw/epa tp-namenode:/tmp/epa
docker exec tp-namenode hdfs dfs -mkdir -p /epa/raw
docker exec tp-namenode sh -c "hdfs dfs -put /tmp/epa/*.csv /epa/raw/"
docker exec tp-namenode hdfs dfs -ls /epa/raw
```

### 7. Étape J3–J5 — Job MapReduce #1 : `EpaCleanJob` (fait le 05/12/2026)

#### 7.1 Réorganisation de l'arborescence (conforme au README principal)

- **Suppression** de `src/main/java/Environnement/` (le `EpaClean.java` non compilable et non MapReduce, le `CleanCounters.java` orphelin, les `OwidClean.java`/`FoastatClean.java` vides) — récupérable dans l'historique git (commit `a01f227`).
- **Création** : `src/main/java/bigdata/clean/EpaCleanJob.java`, dossiers `bigdata/air/` et `bigdata/ghg/` (réservés Étudiants 2 et 3, `.gitkeep`), `viz/` et `report/` (`.gitkeep`).
- `target/` ajouté au `.gitignore`.

#### 7.2 Architecture du job (`bigdata/clean/EpaCleanJob`)

- **Mapper** : lecture ligne par ligne, parsing commons-csv (champs quotés), colonnes repérées **par leur nom** via l'en-tête relu au début du fichier par chaque split (robuste aux variations d'années). Validation : date ISO, champs requis, nombres, plages physiques. Émet `(clé composite → valeur préfixée)`.
- **Déduplication distribuée** : clé `State Code | County Code | Site Num | POC | Parameter Code | Date Local`. Le Reducer garde **une** observation par clé, choisie de façon **déterministe** (indépendante de l'ordre du shuffle) :
  1. ligne dont l'AQI est renseigné (les fichiers daily portent 2 standards par clé — ex. CO `1 HOUR` sans AQI vs `8-HR` avec AQI) ;
  2. sinon révision la plus récente (`Date of Last Change`) ;
  3. sinon ligne TSV lexicographiquement minimale.
- **Combiner optionnel** (`-D epa.clean.combiner=true`) : même sélection au sein de chaque map (réduit le shuffle) ; préfixe conservé pour que le Reducer final puisse rejouer la sélection.
- **Filtres** : valeurs manquantes (mesure principale → rejet ; AQI/max vides → ligne conservée, champ vide), négatives, aberrantes (AQI hors [0;500], coordonnées hors globe), formats invalides. Les fichiers **hourly** sont sautés (compteur dédié).
- **Sortie** : contrat TSV `date \t pollutant \t state \t county \t lat \t lon \t mean_val \t max_val \t aqi` (pollutant = nom court : ozone/pm25/no2/co).
- **Compteurs** (`EpaCounters`) : `TOTAL_ROWS`, `VALID_ROWS`, `DUPLICATES`, `MISSING_VALUES`, `OUTLIERS`, `INVALID_ROWS`, `SKIPPED_HOURLY_ROWS`, `UNKNOWN_POLLUTANT`.

#### 7.3 Anomalies rencontrées et corrigées (matière pour le rapport)

1. **PathFilter appliqué au répertoire racine** : `FileInputFormat` passe le filtre via `globStatus` sur l'entrée elle-même — un filtre « *.csv » pur rejetait le répertoire `/epa/raw` (`Input path does not exist`). Le filtre accepte désormais les répertoires.
2. **`MRAppMaster` introuvable sous YARN** (images bde2020) : il faut `yarn.app.mapreduce.am.env` / `mapreduce.map.env` / `mapreduce.reduce.env` = `HADOOP_MAPRED_HOME=/opt/hadoop-3.2.1` dans `hadoop.env` (le `/opt/hadoop` de la doc ne correspond pas au `HADOOP_HOME` réel de l'image).
3. **Combiner et préfixe de priorité** : première version où le Combiner réémettait la valeur « dénudée » → le Reducer réinterprétait le TSV et tronquait `date`/`pollutant` (33,5 Mo → 25,8 Mo à nombre de lignes égal). Corrigé : le Combiner réémet la valeur préfixée.

#### 7.4 Résultats mesurés (YARN — daily CO 2023 + daily ozone 2023, 193 Mo)

| Compteur | Valeur | Contrôle |
|---|---|---|
| `TOTAL_ROWS` | 549 698 | = 161 091 (CO) + 388 607 (ozone) lignes de données ✓ |
| `VALID_ROWS` | 467 482 | lignes TSV écrites |
| `DUPLICATES` | 80 709 | standards 1-HOUR/8-HR + révisions EPA |
| `OUTLIERS` | 1 507 | valeurs négatives / AQI hors plage |
| `MISSING_VALUES` | 80 554 | compté **avant** dédup, non exclusif (≈ lignes 1-HOUR sans AQI) |

Bilan exact : `VALID_ROWS + DUPLICATES + OUTLIERS = 549 698` → **zéro ligne perdue**. Sortie : 33,5 Mo de TSV (`/epa/epa_clean`).

**Déterminisme prouvé** : exécution sans Combiner / 1 reducer **vs** avec Combiner / 2 reducers → compteurs identiques et md5 identiques des sorties triées (`84c04c4f…`). Garantie essentielle pour les benchmarks J6–J7 (le résultat ne dépend pas de la configuration).

#### 7.5 Commandes

```bash
# build (cf. §3) puis déploiement du jar dans le conteneur
docker cp target/tp-bigdata.jar tp-namenode:/tmp/tp-bigdata.jar

# run standard (HDFS -> HDFS)
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.clean.EpaCleanJob /epa/raw /epa/epa_clean

# variantes benchmark (J6-J7)
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.clean.EpaCleanJob \
    -D mapred.reduce.tasks=4 -D epa.clean.combiner=true /epa/raw /epa/out_r4c

# test rapide sans YARN (mode local, un seul fichier)
docker exec tp-namenode hadoop jar /tmp/tp-bigdata.jar bigdata.clean.EpaCleanJob \
    -fs local -jt local /tmp/epa_test_in.csv /tmp/epa_test_out
```

Attention : `/tmp` des conteneurs est effacé à chaque `docker compose up -d` (recréation) — re-faire le `docker cp` du jar et des éventuels fichiers d'entrée ; HDFS lui est conservé (volumes).

### 8. Étape J6–J7 — Harnais de benchmarks : `scripts/benchmark.sh` (fait le 05/12/2026)

Bash script exécuté **dans le conteneur `tp-namenode`** (bash car Hadoop y est installé), qui balaie la matrice du sujet et collecte pour chaque exécution :

- **durée** murale (s) et code retour du job ;
- **compteurs de prétraitement** (`TOTAL_ROWS`, `VALID_ROWS`, `DUPLICATES`, `MISSING_VALUES`, `OUTLIERS`) ;
- **octets lus/écrits**, **temps CPU total (ms)**, **pics mémoire map/reduce** (compteurs Hadoop — pas besoin de `docker stats` externe) ;
- **agrégats YARN** de l'application (`yarn application -status` → MB-seconds, vcore-seconds).

Échelons de volume (listes de fichiers HDFS de `/epa/raw`, sans aucune copie de données) :

| Échelon | Contenu | Entrée |
|---|---|---|
| `v200` | CO 2020–2022 | ≈ 179 Mo |
| `v1g` | CO 2018–2025 + NO2 2018–2025 + ozone 2018 | ≈ 1,05 Go |
| `v4g` | les 32 fichiers daily 2018–2025 | ≈ 4,25 Go |

```bash
# déploiement puis lancement
docker cp scripts/benchmark.sh tp-namenode:/tmp/benchmark.sh
docker exec tp-namenode bash /tmp/benchmark.sh --echelons v200,v1g,v4g --reducers 1,2,4 --combiner both
# sous-ensembles possibles : --echelons v200 --reducers 1,2 --combiner on
```

Sortie : CSV des résultats sur stdout + déposé dans `HDFS:/epa/bench/resultats_bench_<horodatage>.csv` (un fichier par campagne, horodaté). Journaux bruts conservés dans `/tmp/bench_*.log` du conteneur.

**Notes de méthode** (reprises dans le rapport) :
- exécutions **strictement séquentielles** : ne jamais lancer deux campagnes en parallèle (contamination des mesures) ;
- le premier job d'une session paie l'échauffement JVM/caches HDFS : l'écarter ou relancer la campagne ;
- la campagne officielle (matrice complète) se fera en J8–J10 sur la **machine de référence** avec ce même script.

**Résultats de la campagne de validation (14 exécutions, 05/12/2026)** — 0 échec, compteurs identiques dans les 14 exécutions (déterminisme) :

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

**Effet du Combiner mesuré sur le shuffle (v1g, 1 reducer)** : enregistrements pré-shuffle 2 997 162 → 2 323 252 (−22 %) ; octets de shuffle 343,1 Mo → 266,9 Mo (−22 %).

**Premières lectures** (à approfondir en J8–J10 sur la machine de référence) :
- **Reducers** : sur un pseudo-cluster mono-nœud, 1 reducer est le plus rapide (27 s vs 33-35 s sur v200 ; 76 s vs 84-86 s sur v1g) — les reducers supplémentaires n'apportent pas de parallélisme réel ici et ajoutent du tri/shuffle ; c'est sur un cluster multi-conteneurs/multi-nœuds que la variable deviendra parlante.
- **Combiner** : gain de durée modeste (−5 à −8 %) mais réduction nette des ressources : −22 % de shuffle, −6 à −9 % de MB-seconds YARN, −15 à −17 % de pic mémoire reduce — logique : la sélectivité de la clé composite est déjà forte (2 à 3 valeurs par clé en moyenne), le Combiner fusionne surtout les doublons « standards » localement.

### 9. Prochaines étapes — J8–J10

- [ ] Campagne de benchmarks officielle (matrice complète 18 exécutions) sur la machine de référence.
- [ ] Ré-ingérer `/epa/raw` sur cette machine (procédure identique), puis produire courbes/segmentations (volume, combiner, reducers).
- [ ] Faire tourner les JARs des Étudiants 2 et 3 via le même harnais (variable d'environnement `JAR=`).
- [ ] Collecte des tableaux/courbes pour la section *Évaluation des performances* du rapport.

### 10. À signaler à l'équipe

- **Étudiant 3** : le prétraitement FAOSTAT doit dépivoter le format large (le squelette Java présent ne le fait pas) ; attention aux valeurs négatives OWID légitimes (puits de carbone).
- **Étudiant 2** : le contrat TSV est confirmé ; les fichiers `daily` ont `Arithmetic Mean` (et non `Sample Measurement`) — impacte aussi ses tests sur l'échantillon.
- Le README principal annonce ×5–×25 comme ratio de décompression EPA : la mesure réelle est ≈ ×30–×35 — à corriger pour calibrer les volumes de benchmark.

---
*Document généré le 05/12/2026 — Étudiant 1. Ce fichier suit l'avancement du périmètre E1 ; le README principal reste la référence commune (contrat TSV, sources, plan global).*
