#!/usr/bin/env python3
"""
Centre de contrôle Uber Tunis (Flask) — http://localhost:5000

  - réserver une course (zones ou clic sur la carte) et suivre son taxi en direct ;
  - piloter la simulation : demande, taille de la flotte, événements par zone,
    heures de pointe, repositionnement, pause ;
  - indicateurs en direct lus dans Elasticsearch, alertes de tension calculées par Spark.

Les commandes sont publiées dans le topic Kafka sim-control, lu par le simulateur.
"""
import json
import os
import random
import threading
import time
import urllib.error
import urllib.request
import uuid

from flask import Flask, jsonify, request, send_from_directory

ES = os.environ.get("ES", "http://localhost:9200")
KAFKA = os.environ.get("KAFKA", "localhost:9092")
KIBANA = os.environ.get("KIBANA", "http://localhost:5601")
ZONES = ["Centre-ville", "Lac", "La Marsa", "Ariana", "Bardo", "Ben Arous"]
HERE = os.path.dirname(os.path.abspath(__file__))

app = Flask(__name__, static_folder=os.path.join(HERE, "static"))
_producer = None
_sim_status = {"value": None, "received": 0.0}


# ------------------------------------------------------------------ Elasticsearch
def es(path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(ES + path, data=data, method="POST" if data else "GET",
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        if e.code == 404:          # index pas encore créé
            return {}
        raise


def search(index, body):
    return es(f"/{index}/_search?ignore_unavailable=true", body)


def recent(minutes, extra=None):
    q = [{"range": {"@timestamp": {"gte": f"now-{minutes}m"}}}]
    return {"bool": {"filter": q + (extra or [])}}


# ------------------------------------------------------------------ Kafka
def producer():
    global _producer
    if _producer is None:
        from kafka import KafkaProducer
        _producer = KafkaProducer(bootstrap_servers=KAFKA, value_serializer=lambda v: json.dumps(v).encode(),
                                  key_serializer=lambda k: k.encode())
    return _producer


def send_command(cmd):
    producer().send("sim-control", key="control", value=cmd)
    producer().flush(timeout=5)


def status_listener():
    """Garde en mémoire le dernier état publié par le simulateur (topic sim-status)."""
    while True:
        try:
            from kafka import KafkaConsumer
            c = KafkaConsumer("sim-status", bootstrap_servers=KAFKA, auto_offset_reset="latest",
                              value_deserializer=lambda b: json.loads(b.decode()))
            for m in c:
                _sim_status.update(value=m.value, received=time.time())
        except Exception:
            time.sleep(5)


# ------------------------------------------------------------------ Pages
@app.get("/")
def index():
    return send_from_directory(app.static_folder, "index.html")


@app.get("/api/config")
def config():
    return jsonify(zones=ZONES, kibana=KIBANA, dashboards=[
        ["Suivi temps réel", f"{KIBANA}/app/dashboards#/view/uber-dashboard"],
        ["Activité & revenus", f"{KIBANA}/app/dashboards#/view/uber-dash-business"],
        ["Tension & tarification", f"{KIBANA}/app/dashboards#/view/uber-dash-surge"],
        ["Chauffeurs", f"{KIBANA}/app/dashboards#/view/uber-dash-drivers"],
    ])


@app.get("/api/overview")
def overview():
    try:
        taxis = search("taxi-locations-live", {"size": 0, "query": recent(1),
                                               "aggs": {"s": {"terms": {"field": "status"}}}})
        waiting = search("client-requests-live", {"size": 0, "query": recent(2, [{"term": {"status": "waiting"}}]),
                                                  "aggs": {"z": {"terms": {"field": "zone", "size": 10}}}})
        trips = search("trips-history", {"size": 0, "query": recent(60), "aggs": {
            "done": {"filter": {"term": {"status": "completed"}}, "aggs": {
                "ca": {"sum": {"field": "fare_tnd"}}, "fare": {"avg": {"field": "fare_tnd"}},
                "rating": {"avg": {"field": "rating"}}}},
            "cancel": {"avg": {"field": "cancelled"}},
            "wait": {"avg": {"field": "wait_min"}}}})
        alerts = search("zone-alerts", {"size": 0, "query": recent(2), "aggs": {
            "z": {"terms": {"field": "zone", "size": 10}, "aggs": {
                "last": {"top_hits": {"size": 1, "sort": [{"@timestamp": "desc"}],
                                      "_source": ["zone", "demand", "supply", "ratio", "surge", "level", "alert", "message"]}}}}}})
    except Exception as e:
        return jsonify(error=f"Elasticsearch injoignable : {e}"), 503

    def buckets(r, name):
        return r.get("aggregations", {}).get(name, {}).get("buckets", [])
    t_agg = trips.get("aggregations", {})
    done = t_agg.get("done", {})
    zones = [b["last"]["hits"]["hits"][0]["_source"] for b in buckets(alerts, "z")]
    sim = _sim_status["value"] if time.time() - _sim_status["received"] < 30 else None
    return jsonify(
        taxis={b["key"]: b["doc_count"] for b in buckets(taxis, "s")},
        waiting=sum(b["doc_count"] for b in buckets(waiting, "z")),
        waiting_by_zone={b["key"]: b["doc_count"] for b in buckets(waiting, "z")},
        last_hour={
            "completed": done.get("doc_count", 0),
            "revenue_tnd": round(done.get("ca", {}).get("value") or 0, 2),
            "avg_fare_tnd": round(done.get("fare", {}).get("value") or 0, 2),
            "avg_rating": round(done.get("rating", {}).get("value") or 0, 2),
            "cancel_rate": round(t_agg.get("cancel", {}).get("value") or 0, 3),
            "avg_wait_min": round(t_agg.get("wait", {}).get("value") or 0, 1),
        },
        zones=sorted(zones, key=lambda z: -z.get("ratio", 0)),
        simulator=sim,
    )


@app.get("/api/map")
def map_data():
    try:
        taxis = search("taxi-locations-live", {"size": 1000, "query": recent(1),
                                               "_source": ["taxi_id", "driver", "lat", "lon", "status", "zone", "speed_kmh"]})
        clients = search("client-requests-live", {"size": 500, "query": recent(2, [{"term": {"status": "waiting"}}]),
                                                  "_source": ["request_id", "pickup_lat", "pickup_lon", "zone", "source"]})
    except Exception as e:
        return jsonify(error=str(e)), 503
    hits = lambda r: [h["_source"] for h in r.get("hits", {}).get("hits", [])]
    return jsonify(taxis=hits(taxis), clients=hits(clients))


@app.get("/api/trips")
def last_trips():
    try:
        r = search("trips-history", {"size": 12, "sort": [{"@timestamp": "desc"}], "_source": [
            "request_id", "driver", "taxi_id", "status", "pickup_zone", "dropoff_zone", "trip_km",
            "fare_tnd", "surge", "wait_min", "rating", "payment", "source", "timestamp"]})
    except Exception as e:
        return jsonify(error=str(e)), 503
    return jsonify([h["_source"] for h in r.get("hits", {}).get("hits", [])])


@app.post("/api/book")
def book():
    p = request.get_json(force=True) or {}
    rid = "web" + uuid.uuid4().hex[:5]
    cmd = {"cmd": "request", "request_id": rid, "client_id": f"CL-WEB{random.randint(100, 999)}"}
    for z in ("pickup_zone", "dropoff_zone"):
        if p.get(z) in ZONES:
            cmd[z] = p[z]
    for f in ("pickup_lat", "pickup_lon", "dropoff_lat", "dropoff_lon"):
        if isinstance(p.get(f), (int, float)):
            cmd[f] = float(p[f])
    try:
        send_command(cmd)
    except Exception as e:
        return jsonify(error=f"Kafka injoignable : {e}"), 503
    return jsonify(request_id=rid, client_id=cmd["client_id"])


@app.get("/api/ride/<rid>")
def ride(rid):
    try:
        c = es(f"/client-requests-live/_doc/{rid}").get("_source")
        trip = es(f"/trips-history/_doc/{rid}").get("_source")
        taxi = es(f"/taxi-locations-live/_doc/{c['taxi_id']}").get("_source") if c and c.get("taxi_id") else None
    except Exception as e:
        return jsonify(error=str(e)), 503
    return jsonify(request=c, taxi=taxi, trip=trip)


ALLOWED = {"set_spawn", "add_taxis", "remove_taxis", "event", "set_rebalance", "set_rush", "pause", "resume"}


@app.post("/api/control")
def control():
    cmd = request.get_json(force=True) or {}
    if cmd.get("cmd") not in ALLOWED:
        return jsonify(error="commande inconnue"), 400
    if cmd["cmd"] == "event" and cmd.get("zone") not in ZONES:
        return jsonify(error="zone inconnue"), 400
    try:
        send_command(cmd)
    except Exception as e:
        return jsonify(error=f"Kafka injoignable : {e}"), 503
    return jsonify(ok=True, sent=cmd)


if __name__ == "__main__":
    threading.Thread(target=status_listener, daemon=True).start()
    port = int(os.environ.get("PORT", 5000))
    print(f"Centre de contrôle : http://localhost:{port}")
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
