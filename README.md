# TP Big Data — Analyse de Données d'Environnement avec Hadoop MapReduce

Projet M2 Informatique (Sujet 2) : analyse de données environnementales avec Hadoop MapReduce — qualité de l'air, émissions de gaz à effet de serre, tendances environnementales.

**Livrables (05/12/2026)** : rapport + codes sources.

## Sources de données (sans clé API — URLs vérifiées le 23/11/2026)

| Axe | Source | Volume | Notes |
|---|---|---|---|
| Qualité de l'air | [EPA AQS AirData](https://aqs.epa.gov/aqsweb/airdata/download_files.html) | ~4,5 MB/an (quotidien) à ~70 MB/an (horaire) par polluant | Zips pré-générés par polluant × année, HTTP direct sans compte. Polluants : ozone (`daily_44201`), PM2.5 (`daily_88101`), NO2 (`daily_42602`), CO (`daily_42101`). Volume scalable de 100 Mo à 10+ Go en cumulant années × polluants |
| Émissions GES | [Our World in Data — CO2](https://github.com/owid/co2-data) | 4,2 MB | CSV long format : pays × année depuis 1751 (CO2, CO2/hab., consommation, énergie, PIB, population) |
| Climat (volet « OMM » du sujet) | [FAOSTAT bulk — Temperature change](https://bulks-faostat.fao.org/production/Environment_Temperature_change_E_All_Data.zip) | 1,6 MB | Variation de température mensuelle par pays, 1961→2025, °C vs moyenne 1951–1980 |
| (secours météo) | [Météo-France — Archive Synop OMM](https://www.data.gouv.fr/datasets/archive-synop-omm) / NOAA GHCN-Daily | 35–117 MB csv.gz | La WMO ne distribue pas de données directement ; le sujet cite l'OMM → passer par ces canaux nationaux |

## Données d'exemple (mini-échantillon pour développer les jobs)

`scripts/fetch_sample_data.py` (100 % bibliothèque standard, zéro dépendance) télécharge et découpe 3 échantillons dans `sample_data/` (ignoré par git, régénérable à volonté) :

```
python3 scripts/fetch_sample_data.py            # --out pour changer le dossier
```

Sortie (testée le 23/11/2026) :

| Fichier | Contenu | Taille |
|---|---|---|
| `epa_ozone_daily_2023_sample.csv` | 139 657 lignes sur 388 607 (6 États : California, Colorado, Florida, New York, Ohio, Texas) | 43 MB |
| `owid_co2.csv` | 56 269 lignes (pays × années, colonnes réduites : `iso_code, country, year, population, gdp, co2, co2_per_capita, consumption_co2, primary_energy_consumption`) | 2,3 MB |
| `faostat_temperature_change.csv` | CSV FAOSTAT brut : 1 ligne par (pays × mois), années en colonnes `Y1961…Y2025` + colonnes de flag | 9,6 MB |

Colonnes utiles d'EPA (`daily_44201`, testé) : `Date Local` (ISO `AAAA-MM-JJ`), `Arithmetic Mean` (moyenne du jour), `1st Max Value` / `1st Max Hour`, `AQI`, `Latitude` / `Longitude`, `State Name`, `County Name`, `City Name`, `Units of Measure` (ppm pour l'ozone). Une ligne = 1 site × 1 jour.

## Points de prétraitement (exigés par le sujet)

- **EPA** : doublons (Site ID + POC + Date), valeurs manquantes/aberrantes, sites avec plusieurs jeux de coordonnées (POC > 1) → choisir une source de vérité par (site, date)
- **OWID** : entités non-pays (`World`, `EU27`, continents…) identifiables par `iso_code` vide → filtrer ou garder selon l'analyse
- **FAOSTAT** : format large (années en colonnes) + colonnes de flag `Y…F` à ignorer ; `Element` = « Temperature change » uniquement ici
- Chiffrer chaque règle de nettoyage avec des **Counters** Hadoop (lignes gardées / rejetées / motif)

## Contenu

- `Sujet 2 - Analyse de Données d'Environnement avec Hadoop MapReduce.pdf` — énoncé du projet
- `scripts/fetch_sample_data.py` — collecte des données d'exemple
- `sample_data/` — échantillons (local uniquement, ignoré par git)
