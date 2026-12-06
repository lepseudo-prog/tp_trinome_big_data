# Rapport Orlane DRAGIN — Infrastructure, collecte massive, prétraitement EPA & évaluation des performances

## Auteur

Orlane DRAGIN — Master 2 Informatique, Université des Antilles

## 1. Rôle et périmètre

Responsable de la crédibilité « Big Data » du projet :

- mise en place de l'environnement Hadoop reproductible (HDFS + YARN mono-machine sous Docker) ;
- collecte massive d'un corpus EPA (objectif du sujet : 3 à 6 Go décompressés) ;
- job MapReduce de prétraitement `EpaCleanJob` avec compteurs ;
- intégration des jobs de qualité de l'air de Matthias COUDOUX sur la sortie plein volume ;
- harnais de benchmarks et analyse des performances.

Les détails d'exécution et le journal des anomalies sont tenus dans `README_Orlane_DRAGIN.md`.

## 2. Environnement et architecture

| Composant | Choix |
|---|---|
| Cluster | 5 conteneurs Docker (`bde2020/hadoop-*:2.0.0-hadoop3.2.1-java8`) : NameNode, DataNode, ResourceManager, NodeManager, HistoryServer |
| Stockage | HDFS `hdfs://namenode:9000`, réplication 1, permissions désactivées |
| Ordonnancement | YARN (4 Go / 2 vcores pour le NodeManager) |
| Build | Maven via conteneur `maven:3.9-eclipse-temurin-17`, cible Java 8, jar « fat » `tp-bigdata.jar` (hadoop-client fourni par le cluster) |
| Données | `data/raw/epa/` monté en lecture seule dans le NameNode (`/mnt/data`) pour l'ingestion sans copie |

```
Internet (EPA AirData)
      │ fetch_full_epa.py
      ▼
data/raw/epa/*.csv ──(hdfs put)──► HDFS /epa/raw        (4,25 Go, 32 fichiers daily)
                                        │
                                        │  EpaCleanJob (MapReduce)
                                        ▼
                              HDFS /epa/epa_clean_full  (TSV contrat, 571 Mo, 8,29 M obs.)
                                        │
              ┌─────────────────────────┴──────────────────────────┐
              ▼                                                    ▼
     AirQualityByZoneJob ──► TopZonesJob               AirQualityDailyJob ──► TemporalJob
     (jobs qualité de l'air — Matthias COUDOUX)
```

## 3. Collecte massive

`scripts/fetch_full_epa.py` (100 % bibliothèque standard) : téléchargement en streaming avec tentatives et backoff, détection des 404, reprise (un CSV déjà présent est ignoré), extraction atomique (`.part` puis renommage) et manifeste (`MANIFEST.tsv`).

Corpus final (mesuré le 05/12/2026) :

| Polluant | Années | Fichiers | CSV | Lignes |
|---|---|---|---|---|
| Ozone (44201) | 2018–2025 | 8 | 1 035 Mo | 3 129 555 |
| PM2.5 (88101) | 2018–2025 | 8 | 2 125 Mo | 5 915 732 |
| NO2 (42602) | 2018–2025 | 8 | 423 Mo | 1 249 887 |
| CO (42101) | 2018–2025 | 8 | 473 Mo | 1 365 114 |
| **Total** | | **32** | **≈ 4,25 Go** | **11 660 288** |

Le ratio réel de décompression des zips EPA est de **×30 à ×35** (et non ×5–×25 comme estimé au départ) — mesure intégrée au dimensionnement des benchmarks.

## 4. Prétraitement — `EpaCleanJob`

### 4.1 Difficultés traitées

1. **CSV quoté** : champs contenant des virgules → parsing `commons-csv`, colonnes repérées **par leur nom** ; l'en-tête est relu au début du fichier par chaque split (les ordres de colonnes varient selon les années).
2. **Multiplicité des observations** : chaque (site, moniteur, jour) apparaît en général **deux fois** dans un fichier daily (standards `1-HOUR` / `8-HR`, dont un seul porte l'AQI) plus des révisions (`Date of Last Change`). Sur le corpus : **28,5 % de lignes en double**.
3. **Données invalides** : valeurs manquantes, moyennes négatives (dérive d'instrument), AQI hors [0 ; 500], coordonnées hors globe.

### 4.2 Architecture MapReduce

- **Mapper** : validation (date ISO, champs requis, nombres finis, plages physiques) puis émission de `(clé composite → ligne préfixée)` ; clé = `State Code | County Code | Site Num | POC | Parameter Code | Date Local` (celle du sujet).
- **Combiner (optionnel)** : sélection « meilleur gagné » locale, réduit le shuffle.
- **Reducer** : sélection finale **déterministe** — AQI renseigné > révision la plus récente > ligne minimale — puis une seule observation par clé. Le déterminisme est vérifié : les sorties avec/sans Combiner et 1/2 reducers ont des **empreintes MD5 identiques**.
- **Compteurs** : `TOTAL_ROWS`, `VALID_ROWS`, `DUPLICATES`, `MISSING_VALUES`, `OUTLIERS`, + `INVALID_ROWS`, `SKIPPED_HOURLY_ROWS`, `UNKNOWN_POLLUTANT`.

### 4.3 Résultats sur le corpus complet (32 fichiers, 4,25 Go — 227 s)

| Compteur | Valeur | Part |
|---|---|---|
| `TOTAL_ROWS` | 11 660 256 | 100 % (= 11 660 288 lignes − 32 en-têtes) |
| `VALID_ROWS` | **8 293 256** | 71,1 % |
| `DUPLICATES` | 3 322 752 | 28,5 % |
| `OUTLIERS` | 44 248 | 0,38 % |
| `MISSING_VALUES` (lignes concernées, avant dédup.) | 3 379 089 | 29,0 % |

Bilan exact : VALID + DOUBLONS + ABERRANTS = TOTAL — **aucune ligne perdue**. Sortie : 571 Mo de TSV (contrat du dépôt), soit une réduction ×7,4 centrée sur l'information utile.

## 5. Intégration du pipeline qualité de l'air (Matthias COUDOUX)

La chaîne de Matthias COUDOUX a été enchaînée directement sur la sortie plein volume (`scripts/benchmark.sh air`) :

| Étape | Classe | Entrée → sortie | Durée | Sortie |
|---|---|---|---|---|
| 1 | `AirQualityByZoneJob` | `epa_clean_full` → stats (état, comté, polluant, année) | 43 s | 1,27 Mo (14 538 zones-années) |
| 2 | `AirQualityTopZonesJob` | stats → top 15 par (polluant, année) | 20 s | 105 Ko |
| 3 | `AirQualityDailyJob` | `epa_clean_full` → statistiques par jour et zone | 72 s | 412 Mo |
| 4 | `AirQualityTemporalJob` | journalier → agrégats mensuels/annuels | 46 s | 16,9 Mo |

**Continuité vérifiée** : `TOTAL_ROWS` d'`AirQualityByZoneJob` = 8 293 256 = `VALID_ROWS` du prétraitement — aucune perte entre pipelines. Rejets en aval : 40 897 (0,49 % — lignes sans AQI) ; observations AQI > 100 : 58 524 (0,71 %) ; AQI > 150 : 11 127 (0,13 %) ; jours-zones agrégés : 4 550 019.

La règle de résolution « préférer la ligne avec AQI renseigné » prise au niveau du prétraitement explique ce faible taux de rejet en aval : les analyses AQI partent d'observations quasi complètes.

Le pipeline GES & climat de l'**Mathieu PHOULCHAND** (`scripts/benchmark.sh ghg` : `GhgClimateCleanJob` puis 3 jobs d'analyse) a également été validé sur le même cluster avec les données OWID + FAOSTAT : les compteurs de prétraitement reproduisent exactement ceux de son journal (OWID : 56 269 lues / 48 306 valides ; FAOSTAT : 172 211 lignes mensuelles valides), les 4 sorties attendues sont produites dans `/ghg/out` et la chaîne complète s'exécute en 155 s.

## 6. Évaluation des performances

### 6.1 Harnais et protocole

`scripts/benchmark.sh` balaie la matrice **volume × Combiner × reducers** en exécutions strictement séquentielles et mesure : durée murale, compteurs, octets lus/écrits, temps CPU, pics mémoire map/reduce, agrégats YARN (`MB-seconds`, `vcore-seconds`). Échelons : `v200` ≈ 179 Mo (CO 2020–2022), `v1g` ≈ 1,05 Go (CO + NO2 + ozone 2018), `v4g` = corpus complet. La **matrice complète (3 échelons × 2 modes Combiner × 3 nombres de reducers = 18 exécutions)** a été exécutée : 0 échec, compteurs strictement identiques partout.

### 6.2 Passage à l'échelle (1 reducer, sans Combiner)

![Passage à l'échelle](figures/01_echelle_volume.png)

| Volume | Durée | Débit | CPU | YARN MB-seconds |
|---|---|---|---|---|
| 0,19 Go (524 k lignes) | 27 s | 7,1 Mo/s | 17,2 s | 72 323 |
| 1,08 Go (3,02 M lignes) | 76 s | 14,2 Mo/s | 104,0 s | 266 104 |
| 4,25 Go (11,66 M lignes) | 211 s | 20,2 Mo/s | 322,0 s | 788 221 |

Le débit croît avec le volume : les coûts fixes (démarrage YARN, JVM, allocation — ≈ 20-25 s) sont amortis. La croissance de la durée est **sous-linéaire** sur la plage étudiée.

### 6.3 Effet du Combiner

![Effet du Combiner](figures/02_effet_combiner.png)

Sur v1g (1 reducer) : enregistrements pré-shuffle **2 997 162 → 2 323 252 (−22,5 %)**, octets de shuffle **343,1 → 266,9 Mo (−22 %)**, MB-seconds YARN −6 %, pic mémoire reduce −17 % (1,09 → 0,91 Go), durée −5 % (76 → 72 s). Sur v4g : durée 211 → 195 s (−7,6 %). Gain en durée modeste car la clé composite est déjà très sélective (2-3 valeurs par clé) — l'intérêt principal du Combiner ici est la **réduction des ressources**, décisive sur un vrai cluster.

### 6.4 Nombre de reducers

![Impact des reducers](figures/03_impact_reducers.png)

Sur ce pseudo-cluster **mono-nœud**, 1 reducer est le plus rapide (v1g : 76 s contre 80-86 s à 2 et 4 reducers) : davantage de reducers n'apporte pas de parallélisme physique et ajoute des tris/transferts. La variable ne sera significative que sur un cluster multi-nœuds.

### 6.5 Données brutes

- `figures/resultats_bench_v200_v1g.csv` — campagne v200 + v1g (12 exécutions) ;
- `figures/resultats_bench_v4g.csv` — échelon complet (2 exécutions) ;
- `figures/resultats_integration.csv` — chaîne qualité de l'air sur le corpus complet ;
- figures régénérables via `python report/epa_pipeline/generer_figures.py`.

## 7. Reproductibilité

Procédure CLI complète (cluster, données, build, jobs, benchmarks, dépannage) dans le `README.md` principal, section **« Guide de lancement »** ; journal détaillé et anomalies corrigées dans `README_Orlane_DRAGIN.md`.

## 8. Conclusion

Le pipeline est validé de bout en bout : environnement Hadoop reproductible, corpus de 4,25 Go collecté de façon reprise-sûre, prétraitement MapReduce réduisant 11,66 M lignes brutes en 8,29 M observations propres (−28,5 % de doublons, 0,38 % d'aberrantes) chiffrées par compteurs, intégration sans perte avec les jobs d'analyse, et une première caractérisation des performances (amortissement des coûts fixes, effet du Combiner sur le shuffle et la mémoire, neutralité du résultat quel que soit la configuration).
