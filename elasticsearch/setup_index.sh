#!/usr/bin/env bash
# Cree le template Elasticsearch pour que les positions soient des geo_point (carte Kibana).
# A lancer UNE fois, avant le simulateur.
set -e
ES=${ES:-http://localhost:9200}

curl -s -X PUT "$ES/_index_template/uber-geo" -H 'Content-Type: application/json' -d '{
  "index_patterns": ["taxi-locations-*", "client-requests-*", "zone-stats", "zone-alerts", "trips-*", "analytics-*"],
  "template": {
    "settings": { "number_of_replicas": 0 },
    "mappings": {
      "properties": {
        "location":         { "type": "geo_point" },
        "pickup_location":  { "type": "geo_point" },
        "dropoff_location": { "type": "geo_point" },
        "status":     { "type": "keyword" },
        "zone":       { "type": "keyword" },
        "taxi_id":    { "type": "keyword" },
        "request_id": { "type": "keyword" },
        "client_id":  { "type": "keyword" },
        "driver":     { "type": "keyword" },
        "pickup_zone":  { "type": "keyword" },
        "dropoff_zone": { "type": "keyword" },
        "payment":    { "type": "keyword" },
        "level":      { "type": "keyword" },
        "source":     { "type": "keyword" },
        "flow":       { "type": "keyword" },
        "alert":      { "type": "boolean" },
        "fare_tnd":   { "type": "float" },
        "revenue_tnd": { "type": "float" },
        "surge":      { "type": "float" },
        "ratio":      { "type": "float" },
        "rating":     { "type": "float" },
        "avg_rating": { "type": "float" },
        "score":      { "type": "float" },
        "wait_min":   { "type": "float" },
        "trip_km":    { "type": "float" },
        "hour":       { "type": "integer" },
        "cancelled":  { "type": "integer" },
        "@timestamp": { "type": "date" }
      }
    }
  }
}'
echo
echo "Template uber-geo cree."
