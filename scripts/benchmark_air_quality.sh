#!/usr/bin/env bash

set -euo pipefail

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
