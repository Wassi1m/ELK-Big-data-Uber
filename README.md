# Uber Tunis — Big Data temps réel

Suivi en temps réel d'une flotte de taxis à Tunis : simulateur → Kafka → Logstash → Elasticsearch → Kibana,
avec Spark Structured Streaming (offre, demande, tension par zone) et Spark batch (analyse de l'historique).

```
simulator.py ──► Kafka ──► Logstash ──► Elasticsearch ──► Kibana (4 tableaux de bord)
     ▲            │  ▲                        ▲
     │            ▼  │                        │
 sim-control   Spark Streaming          Spark batch (historical_analysis.py)
     ▲         (zone-stats, zone-alerts)
     │
 Centre de contrôle (webapp, :5000)
```

## Lancement

```bash
python3 -m venv venv && source venv/bin/activate && pip install -r requirements.txt
./start.sh                                   # tout : Docker, modèle d'index, simulateur, Spark, Kibana, webapp
SIM_ARGS="--taxis 60 --rebalance --rush" ./start.sh   # avec options du simulateur
./check_pipeline.sh                          # vérification de bout en bout
./stop.sh                                    # sauvegarde Kibana puis arrêt (données conservées)
```

> Le port 9200 doit être libre : `start.sh` s'arrête si un autre conteneur Elasticsearch l'occupe.

## Accès local

| Service | Adresse |
|---|---|
| **Centre de contrôle** | http://localhost:5000 |
| Kibana — Suivi temps réel | http://localhost:5601/app/dashboards#/view/uber-dashboard |
| Kibana — Activité & revenus | http://localhost:5601/app/dashboards#/view/uber-dash-business |
| Kibana — Tension & tarification | http://localhost:5601/app/dashboards#/view/uber-dash-surge |
| Kibana — Chauffeurs | http://localhost:5601/app/dashboards#/view/uber-dash-drivers |
| Kafka UI | http://localhost:8085 |
| Elasticsearch | http://localhost:9200 |
| Jupyter (jeton `admin`) / Spark UI | http://localhost:8888 / http://localhost:4040 |

## Fonctionnalités

### Simulateur (`simulator/simulator.py`)
- Taxis et clients sur 6 zones pondérées, attribution au taxi libre le plus proche (Haversine), annulation après 90 s.
- **Tarification** : prise en charge 2 TND + 0,8 TND/km (minimum 4 TND), **majoration dynamique** par zone selon le rapport clients en attente / taxis libres (jusqu'à ×2,5).
- **Fiche de course** (topic `trips`) : tarif, majoration, attente, temps d'approche, durée, moyen de paiement, **note du chauffeur**.
- **Repositionnement** (`--rebalance`) : les taxis libres se dirigent vers les zones en tension.
- **Heures de pointe** (`--rush`) : la demande suit un profil horaire (pics 7–9 h et 17–19 h).
- **Pilotage à distance** par le topic `sim-control` (demande, flotte, événements, réservations, pause).
- Cadence fixe (le temps de calcul n'allonge plus la période) ; les demandes ne sont republiées qu'en attente ou à chaque changement d'état (`--resend-all` pour l'ancien comportement).

| Option | Défaut | Rôle |
|---|---|---|
| `--taxis` | 40 | taille de la flotte |
| `--spawn` | 0.4 | nouveaux clients par seconde |
| `--tick` / `--speedup` | 1 s / ×10 | cadence et accélération du temps simulé |
| `--rebalance`, `--rush`, `--resend-all` | off | voir ci-dessus |

### Centre de contrôle (`webapp/`, Flask)
- **Réserver une course** (par zone ou en cliquant départ/arrivée sur la carte) et **suivre son taxi en direct** : attribution, temps d'arrivée estimé, prise en charge, tarif, note.
- **Piloter la simulation** : curseur de demande, ±10 taxis, afflux ×3/×5/×10 dans une zone pendant 2 min, repositionnement, heures de pointe, pause.
- Carte Leaflet des taxis et clients, indicateurs de la dernière heure, tension par zone (Spark), dernières courses, liens vers Kibana.

### Spark
- `notebooks/streaming_stats.py` (temps réel) : offre/demande par zone (fenêtres de 30 s → `zone-stats`) et **tension** : ratio clients/taxi libre, majoration conseillée, niveau `normal / tendu / critique`, alerte (fenêtres glissantes d'1 min → `zone-alerts`).
- `notebooks/historical_analysis.py` (batch) : indicateurs par zone (demandes, annulations, attente moyenne et p90, CA), activité par heure, **classement des chauffeurs** (score = 60 % CA + 40 % note), flux origine → destination, moyens de paiement → index `analytics-*`.
  ```bash
  docker exec -w /home/jovyan/work pyspark-jupyter spark-submit historical_analysis.py
  ```

### Kibana (`kibana/setup_kibana.py`)
Quatre tableaux de bord reliés par une barre de navigation :
1. **Suivi temps réel** — carte, statuts, offre et demande par zone.
2. **Activité & revenus** — CA, courses, tarif moyen, attente, taux d'annulation, note ; CA par paiement et par zone, flux origine → destination, activité horaire.
3. **Tension & tarification dynamique** — zones en alerte, ratio demande/offre dans le temps, majoration conseillée, tableau des alertes.
4. **Chauffeurs** — classement, distribution des notes, classement et analyse par zone issus de Spark.

`python kibana/setup_kibana.py` crée les tableaux de bord absents ; `--force` les recrée tous.

## Topics et index

| Topic Kafka | Producteur | Index Elasticsearch |
|---|---|---|
| `taxi-locations` | simulateur | `taxi-locations-live`, `taxi-locations-history` |
| `client-requests` | simulateur | `client-requests-live`, `client-requests-history` |
| `trips` | simulateur | `trips-history` |
| `zone-stats` | Spark Streaming | `zone-stats` |
| `zone-alerts` | Spark Streaming | `zone-alerts` |
| `sim-control` | centre de contrôle | — (lu par le simulateur) |
| `sim-status` | simulateur | — (lu par le centre de contrôle) |
| — | Spark batch | `analytics-zones`, `-hours`, `-drivers`, `-flows` |
