"""
Analyse batch de l'historique des courses avec Spark.

Lit l'index Elasticsearch trips-history (fiches de course produites par le
simulateur), calcule les indicateurs metier et les reecrit dans Elasticsearch
pour Kibana :
  - analytics-zones   : courses, annulations, attente, tarif, chiffre d'affaires par zone
  - analytics-hours   : activite et revenus par heure
  - analytics-drivers : classement des chauffeurs (CA, courses, note, score)
  - analytics-flows   : flux origine -> destination les plus frequents

Dans Jupyter : %run historical_analysis.py      En ligne de commande : python historical_analysis.py
La lecture passe par l'API REST d'Elasticsearch (search_after), ce qui evite de
dependre du connecteur ES-Hadoop et de sa compatibilite avec la version de Spark.
"""
import json
import os
import urllib.request
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window, functions as F

ES = os.environ.get("ES", "http://elasticsearch:9200")
SOURCE = "trips-history"
FIELDS = ["request_id", "driver", "taxi_id", "status", "cancelled", "pickup_zone", "dropoff_zone",
          "trip_km", "surge", "fare_tnd", "payment", "rating", "wait_min", "pickup_eta_min",
          "duration_min", "hour", "source", "@timestamp"]


def es(method, path, body=None, ndjson=False):
    data = None
    if body is not None:
        data = body.encode() if ndjson else json.dumps(body).encode()
    ctype = "application/x-ndjson" if ndjson else "application/json"
    req = urllib.request.Request(ES + path, data=data, method=method, headers={"Content-Type": ctype})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        if method == "DELETE" and e.code == 404:
            return {}
        raise


def read_index(index, page=5000):
    """Lit tout l'index par pages triees (search_after)."""
    rows, after = [], None
    while True:
        body = {"size": page, "_source": FIELDS, "sort": [{"@timestamp": "asc"}, {"request_id": "asc"}],
                "query": {"match_all": {}}}
        if after:
            body["search_after"] = after
        hits = es("POST", f"/{index}/_search", body)["hits"]["hits"]
        if not hits:
            return rows
        rows += [h["_source"] for h in hits]
        after = hits[-1]["sort"]


def write_index(index, df):
    """Remplace l'index par le contenu du DataFrame (requete bulk)."""
    es("DELETE", f"/{index}")
    now = datetime.now(timezone.utc).isoformat()
    docs = [r.asDict() for r in df.collect()]
    if not docs:
        return 0
    lines = []
    for d in docs:
        d["@timestamp"] = now
        lines.append(json.dumps({"index": {"_index": index}}))
        lines.append(json.dumps(d, default=str))
    es("POST", "/_bulk?refresh=true", "\n".join(lines) + "\n", ndjson=True)
    return len(docs)


spark = SparkSession.builder.appName("uber-historical-analysis").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw = read_index(SOURCE)
print(f"{len(raw)} fiches de course lues dans {SOURCE}")
if not raw:
    raise SystemExit("Aucune course : lancer le simulateur quelques minutes, puis relancer l'analyse.")

schema = ("request_id string, driver string, taxi_id string, status string, cancelled int, "
          "pickup_zone string, dropoff_zone string, trip_km double, surge double, fare_tnd double, "
          "payment string, rating double, wait_min double, pickup_eta_min double, duration_min double, "
          "hour int, source string, ts string")
DOUBLES = {"trip_km", "surge", "fare_tnd", "rating", "wait_min", "pickup_eta_min", "duration_min"}
INTS = {"cancelled", "hour"}


def typed(f, v):
    if v is None:
        return None
    if f in DOUBLES:
        return float(v)
    if f in INTS:
        return int(v)
    return str(v)


trips = spark.createDataFrame([tuple(typed(f, r.get(f)) for f in FIELDS) for r in raw], schema)
trips = trips.dropDuplicates(["request_id"]).cache()
done = trips.filter(F.col("status") == "completed")

# --- chronologie et indicateurs par zone
zones = (trips.groupBy(F.col("pickup_zone").alias("zone"))
         .agg(F.count("*").alias("requests"),
              F.sum(F.when(F.col("status") == "completed", 1).otherwise(0)).alias("completed"),
              F.sum("cancelled").alias("cancelled"),
              F.round(F.avg("wait_min"), 2).alias("avg_wait_min"),
              F.round(F.expr("percentile_approx(wait_min, 0.9)"), 2).alias("p90_wait_min"),
              F.round(F.avg(F.when(F.col("status") == "completed", F.col("fare_tnd"))), 3).alias("avg_fare_tnd"),
              F.round(F.sum("fare_tnd"), 3).alias("revenue_tnd"),
              F.round(F.avg("surge"), 2).alias("avg_surge"))
         .withColumn("cancel_rate", F.round(F.col("cancelled") / F.col("requests"), 3))
         .withColumn("share", F.round(F.col("requests") / F.sum("requests").over(Window.partitionBy()), 3))
         .orderBy(F.desc("requests")))
# --- fin

hours = (trips.groupBy("hour")
         .agg(F.count("*").alias("requests"),
              F.sum(F.when(F.col("status") == "completed", 1).otherwise(0)).alias("completed"),
              F.round(F.sum("fare_tnd"), 3).alias("revenue_tnd"),
              F.round(F.avg("wait_min"), 2).alias("avg_wait_min"))
         .orderBy("hour"))

drivers = (done.groupBy("driver", "taxi_id")
           .agg(F.count("*").alias("trips"),
                F.round(F.sum("fare_tnd"), 3).alias("revenue_tnd"),
                F.round(F.sum("trip_km"), 1).alias("km"),
                F.round(F.avg("rating"), 2).alias("avg_rating"),
                F.round(F.avg("pickup_eta_min"), 2).alias("avg_pickup_min")))
# score : 60 % chiffre d'affaires normalise + 40 % note normalisee
w = Window.partitionBy()
drivers = (drivers
           .withColumn("score", F.round(100 * (0.6 * F.col("revenue_tnd") / F.max("revenue_tnd").over(w)
                                              + 0.4 * F.col("avg_rating") / F.lit(5.0)), 1))
           .withColumn("rank", F.row_number().over(Window.orderBy(F.desc("score"))))
           .orderBy("rank"))

flows = (done.groupBy("pickup_zone", "dropoff_zone")
         .agg(F.count("*").alias("trips"), F.round(F.avg("trip_km"), 2).alias("avg_km"),
              F.round(F.sum("fare_tnd"), 3).alias("revenue_tnd"))
         .withColumn("flow", F.concat_ws(" → ", "pickup_zone", "dropoff_zone"))
         .orderBy(F.desc("trips")))

payments = done.groupBy("payment").agg(F.count("*").alias("trips"), F.round(F.sum("fare_tnd"), 3).alias("revenue_tnd"))

print("\n=== Indicateurs par zone ===");            zones.show(truncate=False)
print("=== Activite par heure ===");                 hours.show(24, truncate=False)
print("=== Top 10 des chauffeurs ===");             drivers.show(10, truncate=False)
print("=== Flux origine -> destination (top 10) ===");  flows.show(10, truncate=False)
print("=== Moyens de paiement ===");                payments.show(truncate=False)

for name, df in (("analytics-zones", zones), ("analytics-hours", hours),
                 ("analytics-drivers", drivers), ("analytics-flows", flows)):
    print(f"{name} : {write_index(name, df)} documents ecrits")

g = trips.agg(F.count("*").alias("n"), F.sum("cancelled").alias("c"), F.sum("fare_tnd").alias("ca")).first()
print(f"\nSynthese : {g['n']} demandes, taux d'annulation {g['c'] / g['n']:.1%}, chiffre d'affaires {g['ca']:.2f} TND")
