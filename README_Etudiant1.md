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
docker run --rm -v "${PWD}:/src" -w //src maven:3.9-eclipse-temurin-17 mvn -B package
```

(Variante : installer Maven 3.9 localement puis `mvn package`.)

**Vérification :** `mvn -B -q validate` exécuté dans le conteneur le 05/12/2026 → **POM valide** (aucune erreur). Note : `mvn package` complet échouera tant que `EpaClean.java` n'aura pas été réécrit (nom de classe ≠ nom de fichier, cf. §1) — attendu avant J3–J5.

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

### 7. Prochaines étapes — J3–J5 : `EpaCleanJob` (vrai job MapReduce)

- [ ] `Mapper` : parsing CSV commons-csv, mapping des colonnes selon `daily`/`hourly` (`Arithmetic Mean` vs `Sample Measurement`), sortie `date \t pollutant \t state \t county \t lat \t lon \t mean_val \t max_val \t aqi` (contrat TSV).
- [ ] Détection doublons *distribuée* : clé composite `State Code | County Code | Site Num | POC | Parameter Code | Date Local` (via un second job `distinct` MapReduce, pas un HashSet).
- [ ] Filtres : valeurs manquantes, négatives, aberrantes (AQI > 500, mean < 0, lat/lon hors US…).
- [ ] Counters Hadoop : `TOTAL_ROWS`, `VALID_ROWS`, `DUPLICATES`, `MISSING_VALUES`, `OUTLIERS` (remplace la classe `Statistics` locale).
- [ ] Premier run du `benchmark.sh` (J6–J7) sur ce job.

### 9. À signaler à l'équipe

- **Étudiant 3** : le prétraitement FAOSTAT doit dépivoter le format large (le squelette Java présent ne le fait pas) ; attention aux valeurs négatives OWID légitimes (puits de carbone).
- **Étudiant 2** : le contrat TSV est confirmé ; les fichiers `daily` ont `Arithmetic Mean` (et non `Sample Measurement`) — impacte aussi ses tests sur l'échantillon.
- Le README principal annonce ×5–×25 comme ratio de décompression EPA : la mesure réelle est ≈ ×30–×35 — à corriger pour calibrer les volumes de benchmark.

---
*Document généré le 05/12/2026 — Étudiant 1. Ce fichier suit l'avancement du périmètre E1 ; le README principal reste la référence commune (contrat TSV, sources, plan global).*
