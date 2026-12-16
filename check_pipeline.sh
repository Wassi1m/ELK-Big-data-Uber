#!/usr/bin/env bash
# Vérifie chaque étape du pipeline Uber Tunis (critères de validation du cahier des charges).
# Usage : ./check_pipeline.sh        (la stack et le simulateur doivent tourner)
cd "$(dirname "$0")" || exit 1
ES=${ES:-http://localhost:9200}
KB=${KB:-http://localhost:5601}
PASS=0; FAIL=0
ok()  { echo "  [OK]   $1"; PASS=$((PASS+1)); }
ko()  { echo "  [KO]   $1"; FAIL=$((FAIL+1)); }
count() { curl -s "$ES/$1/_count" | python3 -c 'import sys,json; print(json.load(sys.stdin).get("count",0))' 2>/dev/null || echo 0; }
offset() {  # somme des offsets de fin d'un topic
  docker exec kafka kafka-run-class kafka.tools.GetOffsetShell --bootstrap-server kafka:29092 --topic "$1" 2>/dev/null \
    | awk -F: '{s+=$3} END {print s+0}'
}

echo "1. Conteneurs"
RUNNING=$(docker compose ps --status running --services 2>/dev/null | wc -l)
[ "$RUNNING" -eq 7 ] && ok "7 conteneurs démarrés" || ko "$RUNNING/7 conteneurs démarrés"

echo "2. Kafka : les topics reçoivent des messages"
T1=$(offset taxi-locations); C1=$(offset client-requests)
H1=$(count taxi-locations-history); Z1=$(count zone-stats); A1=$(count zone-alerts); R1=$(count trips-history)
sleep 10
T2=$(offset taxi-locations); C2=$(offset client-requests)
[ "$T2" -gt "$T1" ] && ok "taxi-locations : +$((T2-T1)) messages en 10 s" || ko "taxi-locations n'avance pas"
[ "$C2" -gt "$C1" ] && ok "client-requests : +$((C2-C1)) messages en 10 s" || ko "client-requests n'avance pas"

echo "3. Elasticsearch : indexation"
H2=$(count taxi-locations-history)
[ "$H2" -gt "$H1" ] && ok "taxi-locations-history : +$((H2-H1)) documents en 10 s (total $H2)" || ko "taxi-locations-history n'augmente pas"
TYPE=$(curl -s "$ES/taxi-locations-live/_mapping/field/location" | python3 -c 'import sys,json; d=json.load(sys.stdin); print(next(iter(d.values()))["mappings"]["location"]["mapping"]["location"]["type"])' 2>/dev/null)
[ "$TYPE" = "geo_point" ] && ok "location est de type geo_point" || ko "location est de type '$TYPE'"
LIVE=$(count taxi-locations-live)
[ "$LIVE" -gt 0 ] && ok "taxi-locations-live : $LIVE taxis (1 document par taxi)" || ko "taxi-locations-live vide"
AGE=$(curl -s "$ES/taxi-locations-live/_search?size=1&sort=@timestamp:desc" | python3 -c '
import sys,json,datetime as d
h=json.load(sys.stdin)["hits"]["hits"][0]["_source"]["timestamp"]
print(round((d.datetime.now(d.timezone.utc)-d.datetime.fromisoformat(h)).total_seconds(),1))' 2>/dev/null)
python3 -c "import sys; sys.exit(0 if float('${AGE:-999}') < 10 else 1)" \
  && ok "dernière position indexée il y a ${AGE} s (< 10 s)" || ko "dernière position trop ancienne (${AGE} s)"

echo "4. Spark : agrégats par zone"
sleep 20; Z2=$(count zone-stats)
[ "$Z2" -gt "$Z1" ] && ok "zone-stats : +$((Z2-Z1)) agrégats en 30 s (total $Z2)" || ko "zone-stats n'avance pas (Spark lancé ?)"

A2=$(count zone-alerts)
[ "$A2" -gt "$A1" ] && ok "zone-alerts : +$((A2-A1)) fenêtres de tension en 30 s (total $A2)" || ko "zone-alerts n'avance pas"
R2=$(count trips-history)
[ "$R2" -gt "$R1" ] && ok "trips-history : +$((R2-R1)) courses terminées ou annulées (total $R2)" || ko "trips-history n'avance pas"

echo "5. Kibana et centre de contrôle"
for D in uber-dashboard uber-dash-business uber-dash-surge uber-dash-drivers; do
  S=$(curl -s -o /dev/null -w '%{http_code}' -H 'kbn-xsrf: true' "$KB/api/saved_objects/dashboard/$D")
  [ "$S" = "200" ] && ok "tableau de bord $D présent" || ko "tableau de bord $D absent (HTTP $S)"
done
S=$(curl -s -o /dev/null -w '%{http_code}' http://localhost:5000/api/overview)
[ "$S" = "200" ] && ok "centre de contrôle opérationnel (http://localhost:5000)" || ko "centre de contrôle injoignable (HTTP $S)"
S=$(curl -s -o /dev/null -w '%{http_code}' -H 'kbn-xsrf: true' "$KB/api/saved_objects/map/uber-map")
[ "$S" = "200" ] && ok "carte uber-map présente" || ko "carte absente (HTTP $S)"
TOP=$(curl -s "$ES/client-requests-history/_search?size=0" -H 'Content-Type: application/json' \
  -d '{"aggs":{"z":{"terms":{"field":"zone","size":1}}}}' | python3 -c 'import sys,json; print(json.load(sys.stdin)["aggregations"]["z"]["buckets"][0]["key"])' 2>/dev/null)
[ -n "$TOP" ] && ok "zone la plus demandée : $TOP" || ko "agrégation par zone impossible"

echo
echo "Résultat : $PASS OK, $FAIL KO"
[ "$FAIL" -eq 0 ]
