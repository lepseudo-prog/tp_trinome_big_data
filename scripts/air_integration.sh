#!/usr/bin/env bash
# =====================================================================
# scripts/air_integration.sh — Intégration J8-J10 (Étudiant 1) :
# enchaîne les jobs d'Étudiant 2 sur la sortie epa_clean plein volume
# produite par EpaCleanJob, chronomètre chaque étape et affiche les
# compteurs. Résultats CSV + HDFS, comme scripts/benchmark.sh.
#
# Prérequis :
#   docker cp target/tp-bigdata.jar tp-namenode:/tmp/tp-bigdata.jar
#   EpaCleanJob déjà exécuté : /epa/epa_clean disponible
#
# Lancement :
#   docker exec tp-namenode bash /tmp/air_integration.sh
# =====================================================================
set -u

JAR="${JAR:-/tmp/tp-bigdata.jar}"
ENTREE="${ENTREE:-/epa/epa_clean}"
DOSSIER_RESULTATS="/epa/bench"
FICHIER_CSV="/tmp/resultats_integration.csv"

echo "job,entree,sortie,duree_s,code_retour,octets_sortie" > "$FICHIER_CSV"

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

valeur() {
  grep -m1 "$2=" "$1" | cut -d= -f2 | tr -d ' '
}

compteur() {
  grep -m1 "$2=" "$1" | cut -d= -f2 | tr -d ' '
}

# ---------------------------------------------------------------- chaîne d'intégration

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
grep -hE '(TOTAL_ROWS|VALID_ROWS|INVALID_ROWS|AQI_ABOVE_100|AQI_ABOVE_150|VALID_ZONES|INVALID_ZONES|VALID_DAYS|INVALID_DAYS)=' /tmp/zone.log /tmp/daily.log /tmp/top.log /tmp/temporal.log 2>/dev/null

echo
echo "=== Aperçu des sorties ==="
echo "--- /epa/air/zone (3 lignes) :"
hdfs dfs -cat /epa/air/zone/part-r-00000 | head -3
echo "--- /epa/air/top (6 lignes) :"
hdfs dfs -cat /epa/air/top/part-r-00000 | head -6

echo
echo "=================== RÉSULTATS ==================="
cat "$FICHIER_CSV"
hdfs dfs -put -f "$FICHIER_CSV" "$DOSSIER_RESULTATS/$(basename "$FICHIER_CSV")"
echo
echo "Résultats déposés dans HDFS : $DOSSIER_RESULTATS/$(basename "$FICHIER_CSV")"
