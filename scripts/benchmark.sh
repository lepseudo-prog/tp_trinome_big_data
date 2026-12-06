#!/usr/bin/env bash
# =====================================================================
# scripts/benchmark.sh — Harnais unique du projet
#
# Un seul script pour lancer les benchmarks et les chaînes d'analyse
# des trois étudiants, sur le cluster Hadoop (conteneur tp-namenode)
# ou en mode local selon la sous-commande :
#
#   benchmark.sh                [options]   matrice EpaCleanJob (défaut)
#   benchmark.sh epa            [options]   idem, explicite
#   benchmark.sh air                        chaîne qualité de l'air (E2) sur HDFS
#   benchmark.sh ghg                        chaîne GES & climat (E3) sur HDFS/YARN
#                                           (MODE=local pour un run hors cluster)
#   benchmark.sh air-local                  chaîne qualité de l'air en mode local
#                                           (workflow Étudiant 2 : mvn + hadoop locaux)
#   benchmark.sh air-bench-local            benchmark local des jobs qualité de l'air
#                                           (produit logs/benchmarks/*.log pour viz/)
#
# Options du mode epa :
#   --echelons v200,v1g,v4g   échelons de volume
#   --reducers 1,2,4          nombres de reducers
#   --combiner both|on|off    modes de Combiner
#
# Variables d'environnement du mode ghg (héritées du script d'Étudiant 3) :
#   MODE=yarn|local  JAR=...  OWID_INPUT=...  FAO_INPUT=...  OUTPUT_BASE=...
#   REDUCERS=1  COMBINER=true|false  RECENT_YEAR=2024  TOP_N=15
#
# Variables du mode air : ENTREE (défaut /epa/epa_clean)
#
# Prérequis communs : stack Hadoop démarrée + jar dans le conteneur :
#   docker cp target/tp-bigdata.jar tp-namenode:/tmp/tp-bigdata.jar
#
# Résultats : CSV sur stdout + déposés dans HDFS (/epa/bench/).
# =====================================================================
set -u

COMMANDE="epa"
if [ $# -gt 0 ]; then
  case "$1" in
    epa|air|ghg|air-local|air-bench-local) COMMANDE="$1"; shift ;;
    -*) COMMANDE="epa" ;;   # options passées directement : mode epa (compatibilité)
    *) echo "Sous-commande inconnue : $1" >&2; sed -n '2,30p' "$0"; exit 2 ;;
  esac
fi

# =====================================================================
# SOUS-COMMANDE epa — matrice de benchmarks EpaCleanJob
# =====================================================================
run_epa() {
  JAR="${JAR:-/tmp/tp-bigdata.jar}"
  CLASSE_JOB="bigdata.clean.EpaCleanJob"
  RACINE_DONNEES="${RACINE_DONNEES:-/epa/raw}"
  DOSSIER_RESULTATS="${DOSSIER_RESULTATS:-/epa/bench}"
  FICHIER_CSV="/tmp/resultats_bench_$(date +%Y%m%d_%H%M%S).csv"

  if [ ! -f "$JAR" ]; then
    echo "ERREUR : $JAR introuvable." >&2
    echo "Déposez d'abord le jar : docker cp target/tp-bigdata.jar tp-namenode:/tmp/tp-bigdata.jar" >&2
    exit 1
  fi

  # --- échelons de volume
  # V200 : CO 2020-2022 (~179 Mo) | V1G : CO + NO2 (8 ans) + ozone 2018 (~1,05 Go)
  # V4G : les 32 fichiers daily 2018-2025 (~4,0 Go)
  liste_annees() {
    local prefixe="$1"; shift
    local resultat="" annee
    for annee in "$@"; do
      resultat="${resultat:+$resultat,}${prefixe}${annee}.csv"
    done
    echo "$resultat"
  }

  annees_toutes="2018 2019 2020 2021 2022 2023 2024 2025"
  L_CO=$(liste_annees "$RACINE_DONNEES/daily_42101_" $annees_toutes)
  L_NO2=$(liste_annees "$RACINE_DONNEES/daily_42602_" $annees_toutes)
  L_O3=$(liste_annees "$RACINE_DONNEES/daily_44201_" $annees_toutes)
  L_PM25=$(liste_annees "$RACINE_DONNEES/daily_88101_" $annees_toutes)

  declare -A ENTREES=(
    [v200]="$(liste_annees "$RACINE_DONNEES/daily_42101_" 2020 2021 2022)"
    [v1g]="${L_CO},${L_NO2},${RACINE_DONNEES}/daily_44201_2018.csv"
    [v4g]="${L_CO},${L_NO2},${L_O3},${L_PM25}"
  )

  # --- options
  echelons="v200"
  reducers="1,2,4"
  mode_combiner="both"
  while [ $# -gt 0 ]; do
    case "$1" in
      --echelons) echelons="$2"; shift 2 ;;
      --reducers) reducers="$2"; shift 2 ;;
      --combiner) mode_combiner="$2"; shift 2 ;;
      *) echo "Option inconnue : $1" >&2; exit 2 ;;
    esac
  done

  valeur() {
    grep -m1 "$2=" "$1" | cut -d= -f2 | tr -d ' '
  }

  nb_octets_entree() {
    local total=0 fichier
    IFS=',' read -ra fichiers <<< "$1"
    for fichier in "${fichiers[@]}"; do
      total=$((total + $(hdfs dfs -stat '%b' "$fichier" 2>/dev/null | tr -d '[:space:]')))
    done
    echo "$total"
  }

  hdfs dfs -mkdir -p "$DOSSIER_RESULTATS"
  echo "bench,echelon,reducers,combiner,duree_s,code_retour,TOTAL_ROWS,VALID_ROWS,DUPLICATES,MISSING_VALUES,OUTLIERS,octets_lus,octets_ecrits,cpu_ms,pic_mem_map_octets,pic_mem_reduce_octets,yarn_mb_seconds,yarn_vcore_seconds" > "$FICHIER_CSV"

  executer_bench() {
    local echelon="$1" entree="$2" nb_reducers="$3" mode="$4"
    local nom="bench_${echelon}_r${nb_reducers}_$( [ "$mode" = on ] && echo comb || echo nocomb )"
    local sortie="$DOSSIER_RESULTATS/$nom"
    local journal="/tmp/${nom}.log"

    hdfs dfs -rm -r -skipTrash "$sortie" >/dev/null 2>&1

    local debut=$SECONDS
    local opts=()
    [ "$nb_reducers" != "defaut" ] && opts+=(-D "mapred.reduce.tasks=$nb_reducers")
    [ "$mode" = "on" ] && opts+=(-D "epa.clean.combiner=true")

    echo ">>> $nom (entree : $entree)"
    if ! hadoop jar "$JAR" "$CLASSE_JOB" "${opts[@]}" "$entree" "$sortie" >"$journal" 2>&1; then
      echo "    ECHEC du job — fin du journal :" >&2
      tail -5 "$journal" >&2
      printf '%s,%s,%s,%s,%s,1,ECHEC\n' "$nom" "$echelon" "$nb_reducers" "$mode" "$((SECONDS - debut))" >> "$FICHIER_CSV"
      return 1
    fi
    local duree=$((SECONDS - debut))

    local octets_lus octets_ecrits cpu_ms pic_map pic_reduce app_id rapport yarn_mb yarn_vcore
    octets_lus=$(valeur "$journal" 'Bytes Read')
    octets_ecrits=$(valeur "$journal" 'Bytes Written')
    cpu_ms=$(valeur "$journal" 'CPU time spent (ms)')
    pic_map=$(valeur "$journal" 'Peak Map Physical memory (bytes)')
    pic_reduce=$(valeur "$journal" 'Peak Reduce Physical memory (bytes)')

    app_id=$(grep -om1 'application_[0-9]*_[0-9]*' "$journal" | head -1)
    yarn_mb="-"; yarn_vcore="-"
    if [ -n "$app_id" ]; then
      rapport=$(yarn application -status "$app_id" 2>/dev/null)
      yarn_mb=$(echo "$rapport" | grep -oE '[0-9]+ MB-seconds' | head -1 | grep -oE '^[0-9]+')
      yarn_vcore=$(echo "$rapport" | grep -oE '[0-9]+ vcore-seconds' | head -1 | grep -oE '^[0-9]+')
      [ -z "$yarn_mb" ] && yarn_mb="-"
      [ -z "$yarn_vcore" ] && yarn_vcore="-"
    fi

    printf '%s,%s,%s,%s,%s,0,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n' \
      "$nom" "$echelon" "$nb_reducers" "$mode" "$duree" \
      "$(valeur "$journal" TOTAL_ROWS)" "$(valeur "$journal" VALID_ROWS)" \
      "$(valeur "$journal" DUPLICATES)" "$(valeur "$journal" MISSING_VALUES)" \
      "$(valeur "$journal" OUTLIERS)" "$octets_lus" "$octets_ecrits" "$cpu_ms" \
      "$pic_map" "$pic_reduce" "$yarn_mb" "$yarn_vcore" >> "$FICHIER_CSV"

    echo "    terminé en ${duree} s — TOTAL=$(valeur "$journal" TOTAL_ROWS) VALID=$(valeur "$journal" VALID_ROWS) DUP=$(valeur "$journal" DUPLICATES)"
  }

  IFS=',' read -ra liste_echelons <<< "$echelons"
  IFS=',' read -ra liste_reducers <<< "$reducers"

  case "$mode_combiner" in
    both) modes="off on" ;;
    on)   modes="on" ;;
    off)  modes="off" ;;
    *) echo "--combiner doit valoir both|on|off" >&2; exit 2 ;;
  esac

  for echelon in "${liste_echelons[@]}"; do
    entree="${ENTREES[$echelon]:-}"
    if [ -z "$entree" ]; then
      echo "Échelon inconnu : $echelon (possibles : v200, v1g, v4g)" >&2
      exit 2
    fi
    echo "--- échelon $echelon : $(nb_octets_entree "$entree") octets d'entrée"
    for nb_reducers in "${liste_reducers[@]}"; do
      for mode in $modes; do
        executer_bench "$echelon" "$entree" "$nb_reducers" "$mode"
      done
    done
  done

  echo
  echo "=================== RÉSULTATS ==================="
  cat "$FICHIER_CSV"
  hdfs dfs -put -f "$FICHIER_CSV" "$DOSSIER_RESULTATS/$(basename "$FICHIER_CSV")"
  echo
  echo "Résultats déposés dans HDFS : $DOSSIER_RESULTATS/$(basename "$FICHIER_CSV")"
}

# =====================================================================
# SOUS-COMMANDE air — chaîne qualité de l'air (Étudiant 2) sur HDFS
# =====================================================================
run_air() {
  JAR="${JAR:-/tmp/tp-bigdata.jar}"
  ENTREE="${ENTREE:-/epa/epa_clean}"
  DOSSIER_RESULTATS="/epa/bench"
  FICHIER_CSV="/tmp/resultats_integration.csv"

  if [ ! -f "$JAR" ]; then
    echo "ERREUR : $JAR introuvable." >&2
    exit 1
  fi

  valeur() {
    grep -m1 "$2=" "$1" | cut -d= -f2 | tr -d ' '
  }

  executer_job() {
    local nom="$1" classe="$2" entree="$3" sortie="$4" options="$5"
    local journal="/tmp/${nom}.log"

    hdfs dfs -rm -r -f -skipTrash "$sortie" >/dev/null 2>&1

    local debut=$SECONDS
    # shellcheck disable=SC2086
    if ! hadoop jar "$JAR" "$classe" $options "$entree" "$sortie" >"$journal" 2>&1; then
      echo ">>> $nom : ECHEC — fin du journal :" >&2
      tail -5 "$journal" >&2
      printf '%s,%s,%s,%s,ECHEC,1\n' "$nom" "$entree" "$sortie" "$((SECONDS - debut))" >> "$FICHIER_CSV"
      return 1
    fi
    local duree=$((SECONDS - debut))
    local octets_sortie
    octets_sortie=$(valeur "$journal" 'Bytes Written')
    printf '%s,%s,%s,%s,%s,0\n' "$nom" "$entree" "$sortie" "$duree" "$octets_sortie" >> "$FICHIER_CSV"
    echo ">>> $nom : ${duree} s (sortie : $octets_sortie octets)"
  }

  echo "job,entree,sortie,duree_s,octets_sortie,code_retour" > "$FICHIER_CSV"

  echo "=== 1/4 AirQualityByZoneJob : epa_clean -> stats par zone (etat, comte, polluant, annee)"
  executer_job zone bigdata.air.AirQualityByZoneJob "$ENTREE" /epa/air/zone ""

  echo "=== 2/4 AirQualityDailyJob : epa_clean -> series quotidiennes globales"
  executer_job daily bigdata.air.AirQualityDailyJob "$ENTREE" /epa/air/daily ""

  echo "=== 3/4 AirQualityTopZonesJob : zones -> top 15 par (polluant, annee)"
  executer_job top bigdata.air.AirQualityTopZonesJob /epa/air/zone /epa/air/top "-D air.top.n=15"

  echo "=== 4/4 AirQualityTemporalJob : quotidiens par zone -> tendances mensuelles/annuelles"
  executer_job temporal bigdata.air.AirQualityTemporalJob /epa/air/daily /epa/air/temporal ""

  echo
  echo "=== Compteurs de validation de la chaîne ==="
  grep -hE '(TOTAL_ROWS|VALID_ROWS|INVALID_ROWS|AQI_ABOVE_100|AQI_ABOVE_150|VALID_ZONES|INVALID_ZONES|VALID_DAYS|INVALID_DAYS)=' \
    /tmp/zone.log /tmp/daily.log /tmp/top.log /tmp/temporal.log 2>/dev/null

  echo
  echo "=================== RÉSULTATS ==================="
  cat "$FICHIER_CSV"
  hdfs dfs -put -f "$FICHIER_CSV" "$DOSSIER_RESULTATS/$(basename "$FICHIER_CSV")"
  echo
  echo "Résultats déposés dans HDFS : $DOSSIER_RESULTATS/$(basename "$FICHIER_CSV")"
}

# =====================================================================
# SOUS-COMMANDE ghg — chaîne GES & climat (Étudiant 3)
# =====================================================================
run_ghg() {
  MODE="${MODE:-yarn}"
  JAR="${JAR:-/tmp/tp-bigdata.jar}"
  OWID_INPUT="${OWID_INPUT:-/ghg/raw/owid_co2.csv}"
  FAO_INPUT="${FAO_INPUT:-/ghg/raw/faostat_temperature_change.csv}"
  OUTPUT_BASE="${OUTPUT_BASE:-/ghg/out}"
  REDUCERS="${REDUCERS:-1}"
  COMBINER="${COMBINER:-true}"
  RECENT_YEAR="${RECENT_YEAR:-2024}"
  TOP_N="${TOP_N:-15}"

  if [ ! -f "$JAR" ]; then
    echo "ERREUR : JAR introuvable : $JAR" >&2
    exit 1
  fi

  EXTRA_OPTS=()
  if [ "$MODE" = "local" ]; then
    EXTRA_OPTS=(-fs local -jt local)
    rm -rf "$OUTPUT_BASE"
  else
    hdfs dfs -rm -r -skipTrash "$OUTPUT_BASE" >/dev/null 2>&1 || true
  fi

  run_job() {
    local classe="$1"; shift
    echo ">>> Lancement de $classe (mode=$MODE, reducers=$REDUCERS, combiner=$COMBINER)"
    hadoop jar "$JAR" "$classe" "${EXTRA_OPTS[@]}" -D "mapred.reduce.tasks=$REDUCERS" "$@"
  }

  # 1. Pretraitement OWID + FAOSTAT
  run_job bigdata.clean.GhgClimateCleanJob \
    -D "ghg.clean.combiner=$COMBINER" \
    "$OWID_INPUT" "$FAO_INPUT" "$OUTPUT_BASE/clean"

  # 2. Agregation mondiale et regionale par source et decennie
  run_job bigdata.ghg.GhgBySourceJob \
    -D "ghg.combiner.enabled=$COMBINER" \
    "$OUTPUT_BASE/clean/owid_clean" "$OUTPUT_BASE/by_source"

  # 3. Top pays emetteurs + evolution mondiale des gaz (CO2, CH4, N2O)
  run_job bigdata.ghg.GhgTopEmittersJob \
    -D "ghg.combiner.enabled=$COMBINER" \
    -D "ghg.recent.year=$RECENT_YEAR" \
    -D "ghg.top.n=$TOP_N" \
    "$OUTPUT_BASE/clean/owid_clean" "$OUTPUT_BASE/top_emitters"

  # 4. Jointure Reduce-Side GES x anomalies de temperature + correlations Pearson
  run_job bigdata.ghg.GhgTempCorrelationJob \
    -D "ghg.combiner.enabled=$COMBINER" \
    "$OUTPUT_BASE/clean/owid_clean" "$OUTPUT_BASE/clean/fao_clean" "$OUTPUT_BASE/correlation"

  echo "OK : pipeline GES & Climat termine dans $OUTPUT_BASE"
}

# =====================================================================
# SOUS-COMMANDE air-local — chaîne qualité de l'air en mode local/hôte
# (workflow Étudiant 2 : mvn + hadoop installés localement, entrée data/epa_clean)
# =====================================================================
run_air_local() {
  JAR="target/tp-bigdata.jar"
  INPUT="${INPUT:-data/epa_clean}"
  OUTPUT="${OUTPUT:-output/full}"
  LOGS="${LOGS:-logs}"
  REDUCERS="${REDUCERS:-1}"
  COMBINER="${COMBINER:-true}"
  TOP_N="${TOP_N:-15}"

  mkdir -p "$OUTPUT" "$LOGS"

  echo "===== COMPILATION ====="
  mvn clean package

  run_job() {
    local classe="$1" input="$2" output="$3" logfile="$4"

    if [ -e "$output" ]; then
      echo "Erreur : sortie deja existante : $output"
      exit 1
    fi

    echo ""
    echo "======================================"
    echo "Job : $classe"
    echo "Entree : $input"
    echo "Sortie : $output"
    echo "======================================"

    {
      time hadoop jar "$JAR" \
        "bigdata.air.$classe" \
        -Dmapreduce.framework.name=local \
        -Dfs.defaultFS=file:/// \
        -Dair.combiner.enabled="$COMBINER" \
        -Dmapreduce.job.reduces="$REDUCERS" \
        -Dair.top.n="$TOP_N" \
        "$input" \
        "$output"
    } 2>&1 | tee "$logfile"

    if [ ! -f "$output/_SUCCESS" ]; then
      echo "Erreur : execution non validee."
      exit 1
    fi

    echo "Job termine avec succes."
  }

  run_job "AirQualityByZoneJob"   "$INPUT"              "$OUTPUT/air_by_zone"   "$LOGS/air_by_zone.log"
  run_job "AirQualityTopZonesJob" "$OUTPUT/air_by_zone" "$OUTPUT/air_top_zones" "$LOGS/air_top_zones.log"
  run_job "AirQualityDailyJob"    "$INPUT"              "$OUTPUT/air_daily"     "$LOGS/air_daily.log"
  run_job "AirQualityTemporalJob" "$OUTPUT/air_daily"   "$OUTPUT/air_temporal"  "$LOGS/air_temporal.log"

  echo "Chaine qualite de l'air terminee dans $OUTPUT"
}

# =====================================================================
# SOUS-COMMANDE air-bench-local — benchmark local des jobs qualité de l'air
# (workflow Étudiant 2 : produit logs/benchmarks/*.log consommés par viz/benchmark_plots.py)
# =====================================================================
run_air_bench_local() {
  JAR="target/tp-bigdata.jar"
  INPUT="data/epa_clean"

  mkdir -p output/benchmarks
  mkdir -p logs/benchmarks

  for reducers in 1 2 4; do
    for combiner in true false; do
      for run in 1 2 3; do

        name="r${reducers}_c${combiner}_run${run}"
        destination="output/benchmarks/${name}"

        if [ -e "$destination" ]; then
          echo "Sortie existante : $destination"
          exit 1
        fi

        echo "===== BENCHMARK ${name} ====="

        {
          /usr/bin/time -p hadoop jar "$JAR" \
            bigdata.air.AirQualityByZoneJob \
            -Dmapreduce.framework.name=local \
            -Dfs.defaultFS=file:/// \
            -Dair.combiner.enabled="$combiner" \
            -Dmapreduce.job.reduces="$reducers" \
            "$INPUT" \
            "$destination"
        } 2>&1 | tee "logs/benchmarks/${name}.log"

      done
    done
  done

  echo "Benchmarks termines."
}

# =====================================================================
# Dispatch
# =====================================================================
case "$COMMANDE" in
  epa)             run_epa "$@" ;;
  air)             run_air ;;
  ghg)             run_ghg ;;
  air-local)       run_air_local ;;
  air-bench-local) run_air_bench_local ;;
esac
