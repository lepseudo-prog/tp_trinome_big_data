#!/usr/bin/env bash

set -euo pipefail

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

    local class="$1"
    local input="$2"
    local output="$3"
    local logfile="$4"

    if [ -e "$output" ]; then
        echo "Erreur : sortie deja existante : $output"
        exit 1
    fi

    echo ""
    echo "======================================"
    echo "Job : $class"
    echo "Entree : $input"
    echo "Sortie : $output"
    echo "======================================"

    {
        time hadoop jar "$JAR" \
            "bigdata.air.$class" \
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

# JOB 1 : STATISTIQUES PAR ZONE

run_job \
    "AirQualityByZoneJob" \
    "$INPUT" \
    "$OUTPUT/air_by_zone" \
    "$LOGS/air_by_zone.log"

# JOB 2 : CLASSEMENT DES ZONES

run_job \
    "AirQualityTopZonesJob" \
    "$OUTPUT/air_by_zone" \
    "$OUTPUT/air_top_zones" \
    "$LOGS/air_top_zones.log"

# JOB 3 : AGREGATION JOURNALIERE

run_job \
    "AirQualityDailyJob" \
    "$INPUT" \
    "$OUTPUT/air_daily" \
    "$LOGS/air_daily.log"

# JOB 4 : ANALYSE TEMPORELLE

run_job \
    "AirQualityTemporalJob" \
    "$OUTPUT/air_daily" \
    "$OUTPUT/air_temporal" \
    "$LOGS/air_temporal.log"

# BILAN FINAL

echo ""
echo "===== BILAN FINAL ====="

for directory in "$OUTPUT"/*; do
    echo ""
    echo "$directory"
    cat "$directory"/part-r-* | wc -l
done

echo ""
echo "Tous les jobs MapReduce sont termines."
