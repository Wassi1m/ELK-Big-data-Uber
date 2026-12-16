#!/bin/bash
# Lance tout le projet Uber Tunis :
#   Docker -> modèle d'index -> simulateur -> Spark Streaming -> tableaux de bord Kibana -> centre de contrôle
# Options du simulateur : SIM_ARGS="--taxis 60 --rebalance --rush" ./start.sh
cd "$(dirname "$0")" || exit 1

if docker ps --format '{{.Names}} {{.Ports}}' | grep -v '^elasticsearch ' | grep -q ':9200->'; then
  echo "❌ Le port 9200 est déjà pris par un autre conteneur :"
  docker ps --format '   {{.Names}}  {{.Ports}}' | grep ':9200->'
  echo "   Arrête-le d'abord (docker stop <nom>)."; exit 1
fi

echo "🐳 Démarrage des conteneurs..."
sudo sysctl -q -w vm.max_map_count=262144
docker compose up -d || exit 1

source venv/bin/activate
pip install -q -r requirements.txt 2>/dev/null

echo -n "⏳ Attente d'Elasticsearch"
until curl -s localhost:9200 >/dev/null; do echo -n "."; sleep 3; done; echo " OK"
./elasticsearch/setup_index.sh > /dev/null && echo "🗂️  Modèle d'index uber-geo appliqué"

echo "🚕 Démarrage du simulateur ${SIM_ARGS} (logs : simulator.log)..."
pkill -f simulator/simulator.py 2>/dev/null
nohup python simulator/simulator.py ${SIM_ARGS} > simulator.log 2>&1 &
echo "   PID $!"

echo "⚡ Démarrage de Spark Structured Streaming (logs : docker exec pyspark-jupyter cat /tmp/streaming.log)..."
if docker exec pyspark-jupyter pgrep -f streaming_stats.py >/dev/null 2>&1; then
  echo "   déjà en cours"
else
  docker exec -d pyspark-jupyter bash -c "cd /home/jovyan/work && python streaming_stats.py > /tmp/streaming.log 2>&1"
fi

echo "🖥️  Démarrage du centre de contrôle (logs : webapp.log)..."
pkill -f webapp/app.py 2>/dev/null
nohup python webapp/app.py > webapp.log 2>&1 &

echo "⏳ 40 s pour laisser arriver les premières données..."
sleep 40

if [ -f kibana/backups/latest.ndjson ]; then
  echo "♻️  Restauration de ta dernière sauvegarde Kibana..."
  ./kibana/restore.sh > /dev/null
fi
python kibana/setup_kibana.py

echo
echo "Centre de contrôle : http://localhost:5000"
echo "Kibana             : http://localhost:5601/app/dashboards#/view/uber-dashboard"
echo "Kafka UI           : http://localhost:8085"
echo "Jupyter            : http://localhost:8888  (token admin)"
echo "Analyse batch      : docker exec pyspark-jupyter python /home/jovyan/work/historical_analysis.py"
echo "Vérification       : ./check_pipeline.sh"
echo "Arrêt              : ./stop.sh"
