#!/usr/bin/env bash
# =====================================================================
# scripts/run_ghg_climate.sh - Pipeline MapReduce GES & Climat (Etudiant 3)
#
# Execute les 4 jobs MapReduce de l'axe GES & Climat (OWID + FAOSTAT) :
#   1. bigdata.clean.GhgClimateCleanJob   -> owid_clean/ + fao_clean/
#   2. bigdata.ghg.GhgBySourceJob         -> by_source/
#   3. bigdata.ghg.GhgTopEmittersJob      -> top_emitters/{details,rankings}/
#   4. bigdata.ghg.GhgTempCorrelationJob  -> correlation/{joined,correlations}/
#
# Usage en mode HDFS / YARN (dans le conteneur tp-namenode) :
#   JAR=/tmp/tp-bigdata.jar \
#   OWID_INPUT=/ghg/raw/owid_co2.csv \
#   FAO_INPUT=/ghg/raw/faostat_temperature_change.csv \
#   OUTPUT_BASE=/ghg/out \
#   bash scripts/run_ghg_climate.sh
#
# Usage en mode local (sans HDFS ni YARN) :
#   MODE=local \
#   JAR=target/tp-bigdata.jar \
#   OWID_INPUT=sample_data/owid_co2.csv \
#   FAO_INPUT=sample_data/faostat_temperature_change.csv \
#   OUTPUT_BASE=output/ghg_climate \
#   bash scripts/run_ghg_climate.sh
# =====================================================================
set -euo pipefail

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
