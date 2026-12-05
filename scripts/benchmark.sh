#!/usr/bin/env bash
# =====================================================================
# scripts/benchmark.sh — Harnais de benchmarks EpaCleanJob (Étudiant 1, J6-J7)
#
# Fait varier (matrice) :
#   1. le volume d'entrée : v200 (~180 Mo) -> v1g (~1,05 Go) -> v4g (~4,0 Go)
#   2. Combiner : activé / désactivé
#   3. nombre de reducers : 1 / 2 / 4
#
# Pour chaque exécution, mesuré depuis les compteurs Hadoop et YARN :
#   - durée (s, murale) et code retour du job
#   - compteurs du prétraitement (TOTAL_ROWS, VALID_ROWS, DUPLICATES,
#     MISSING_VALUES, OUTLIERS)
#   - octets lus / écrits, temps CPU total, pics de mémoire map/reduce
#   - agrégats YARN de l'application (MB-seconds, vcore-seconds)
#
# Résultats : CSV affiché sur stdout + déposé dans HDFS.
#
# Prérequis :
#   - stack Hadoop démarrée (docker compose up -d) et saine
#   - jar dans le conteneur :
#       docker cp target/tp-bigdata.jar tp-namenode:/tmp/tp-bigdata.jar
#   - corpus daily 2018-2025 ingéré dans HDFS (/epa/raw) :
#       docker exec tp-namenode hdfs dfs -put -f /mnt/data/raw/epa/*.csv /epa/raw/
#
# Lancement (depuis la racine du projet) :
#   docker cp scripts/benchmark.sh tp-namenode:/tmp/benchmark.sh
#   docker exec tp-namenode bash /tmp/benchmark.sh \
#       --echelons v200,v1g,v4g --reducers 1,2,4 --combiner both
#
# Options :
#   --echelons v200,v1g,v4g   sous-ensemble d'échelons de volume
#   --reducers 1,2,4          sous-ensemble de nombres de reducers
#   --combiner both|on|off    modes de Combiner à balayer
#
# Remarques :
#   - le premier job d'une session est plus lent (JVM, caches) : écarter
#     éventuellement la première mesure ou relancer le script deux fois ;
#   - campagne officielle (J8-J10) : exécuter la matrice complète sur la
#     machine de référence, avec les mêmes données ingérées au préalable.
# =====================================================================
set -u

JAR="${JAR:-/tmp/tp-bigdata.jar}"
CLASSE_JOB="bigdata.clean.EpaCleanJob"
RACINE_DONNEES="${RACINE_DONNEES:-/epa/raw}"
DOSSIER_RESULTATS="${DOSSIER_RESULTATS:-/epa/bench}"
FICHIER_CSV="/tmp/resultats_bench_$(date +%Y%m%d_%H%M%S).csv"

# ---------------------------------------------------------------- utilitaires
usage() {
  sed -n 's/^# \{0,1\}//p' "$0" | head -40
  exit 2
}

valeur() {
  # valeur <journal> <nom de compteur> -> valeur brute du compteur
  grep -m1 "$2=" "$1" | cut -d= -f2 | tr -d ' '
}

nb_octets_entree() {
  # somme des tailles (octets) d'une liste de fichiers HDFS séparés par des virgules
  local total=0 fichier
  IFS=',' read -ra fichiers <<< "$1"
  for fichier in "${fichiers[@]}"; do
    total=$((total + $(hdfs dfs -stat '%b' "$fichier" 2>/dev/null | tr -d '[:space:]')))
  done
  echo "$total"
}

# ------------------------------------------------------------- échelons de volume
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

# ---------------------------------------------------------------- options
echelons="v200"
reducers="1,2,4"
mode_combiner="both"

while [ $# -gt 0 ]; do
  case "$1" in
    --echelons) echelons="$2"; shift 2 ;;
    --reducers) reducers="$2"; shift 2 ;;
    --combiner) mode_combiner="$2"; shift 2 ;;
    *) usage ;;
  esac
done

# ---------------------------------------------------------------- prérequis
if [ ! -f "$JAR" ]; then
  echo "ERREUR : $JAR introuvable." >&2
  echo "Déposez d'abord le jar : docker cp target/tp-bigdata.jar tp-namenode:/tmp/tp-bigdata.jar" >&2
  exit 1
fi
hdfs dfs -mkdir -p "$DOSSIER_RESULTATS"

echo "bench,echelon,reducers,combiner,duree_s,code_retour,TOTAL_ROWS,VALID_ROWS,DUPLICATES,MISSING_VALUES,OUTLIERS,octets_lus,octets_ecrits,cpu_ms,pic_mem_map_octets,pic_mem_reduce_octets,yarn_mb_seconds,yarn_vcore_seconds" > "$FICHIER_CSV"

# ---------------------------------------------------------------- un benchmark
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

# ---------------------------------------------------------------- campagne
IFS=',' read -ra liste_echelons <<< "$echelons"
IFS=',' read -ra liste_reducers <<< "$reducers"

case "$mode_combiner" in
  both) modes="off on" ;;
  on)   modes="on" ;;
  off)  modes="off" ;;
  *) usage ;;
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
hdfs dfs -put -f "$FICHIER_CSV" "$DOSSIER_RESULTATS/resultats_bench.csv"
echo
echo "Résultats déposés dans HDFS : $DOSSIER_RESULTATS/resultats_bench.csv"
