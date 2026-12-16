"""
Spark Structured Streaming : statistiques par zone toutes les 30 s.
Lit Kafka (taxi-locations + client-requests), calcule :
  - taxis disponibles / en course par zone
  - demandes en attente par zone
  - ratio demande / offre, niveau de tension, majoration conseillee et alerte
et renvoie les resultats dans Kafka -> Logstash -> Kibana :
  - topic zone-stats  : offre et demande par zone (fenetres de 30 s)
  - topic zone-alerts : tension par zone (fenetres glissantes de 1 min, pas de 15 s)

Dans Jupyter :  %run streaming_stats.py
En ligne de commande (start.sh) : python streaming_stats.py   (reste actif)
"""
import pyspark
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StringType, DoubleType

# Package Kafka adapte a la version de Spark de l'image
spark_ver = pyspark.__version__
scala_ver = "2.13" if spark_ver.startswith("4") else "2.12"
kafka_pkg = f"org.apache.spark:spark-sql-kafka-0-10_{scala_ver}:{spark_ver}"

spark = (SparkSession.builder
         .appName("uber-zone-stats")
         .config("spark.jars.packages", kafka_pkg)
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

BOOTSTRAP = "kafka:29092"

taxi_schema = (StructType()
               .add("taxi_id", StringType()).add("status", StringType())
               .add("zone", StringType()).add("lat", DoubleType())
               .add("lon", DoubleType()).add("timestamp", StringType()))

client_schema = (StructType()
                 .add("request_id", StringType()).add("status", StringType())
                 .add("zone", StringType()).add("trip_km", DoubleType())
                 .add("timestamp", StringType()))


def read_topic(topic, schema):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", "latest")
            .load()
            .select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
            .select("d.*")
            .withColumn("ts", F.to_timestamp("timestamp")))


taxis = read_topic("taxi-locations", taxi_schema)
clients = read_topic("client-requests", client_schema)

WINDOW = "30 seconds"

taxi_stats = (taxis.withWatermark("ts", "1 minute")
              .groupBy(F.window("ts", WINDOW), "zone")
              .agg(F.approx_count_distinct(F.when(F.col("status") == "available", F.col("taxi_id"))).alias("taxis_available"),
                   F.approx_count_distinct(F.when(F.col("status") != "available", F.col("taxi_id"))).alias("taxis_busy"))
              .withColumn("type", F.lit("taxis")))

client_stats = (clients.withWatermark("ts", "1 minute")
                .groupBy(F.window("ts", WINDOW), "zone")
                .agg(F.approx_count_distinct(F.when(F.col("status") == "waiting", F.col("request_id"))).alias("clients_waiting"),
                     F.approx_count_distinct(F.when(F.col("status") == "completed", F.col("request_id"))).alias("trips_completed"),
                     F.approx_count_distinct(F.when(F.col("status") == "cancelled", F.col("request_id"))).alias("trips_cancelled"),
                     F.round(F.avg("trip_km"), 2).alias("avg_trip_km"))
                .withColumn("type", F.lit("clients")))


def to_kafka(df, name):
    out = (df.withColumn("timestamp", F.date_format(F.col("window.end"), "yyyy-MM-dd'T'HH:mm:ssXXX"))
             .drop("window")
             .select(F.col("zone").alias("key"), F.to_json(F.struct("*")).alias("value")))
    return (out.writeStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("topic", "zone-stats")
            .option("checkpointLocation", f"/tmp/checkpoints/{name}")
            .outputMode("update")
            .start())


q1 = to_kafka(taxi_stats, "taxi_stats")
q2 = to_kafka(client_stats, "client_stats")

# ---------------------------------------------------------------- Tension et alertes
# On fusionne les deux flux pour calculer offre ET demande dans la meme fenetre.
ALERT_RATIO = 2.0      # plus de 2 clients en attente par taxi libre => alerte
events = (taxis.select("zone", "ts", "status", F.col("taxi_id").alias("id"), F.lit("taxi").alias("kind"))
          .unionByName(clients.select("zone", "ts", "status", F.col("request_id").alias("id"), F.lit("client").alias("kind"))))

tension = (events.withWatermark("ts", "1 minute")
           .groupBy(F.window("ts", "1 minute", "15 seconds"), "zone")
           .agg(F.approx_count_distinct(F.when((F.col("kind") == "client") & (F.col("status") == "waiting"), F.col("id"))).alias("demand"),
                F.approx_count_distinct(F.when((F.col("kind") == "taxi") & (F.col("status") == "available"), F.col("id"))).alias("supply"),
                F.approx_count_distinct(F.when(F.col("kind") == "taxi", F.col("id"))).alias("fleet"))
           .withColumn("ratio", F.round(F.col("demand") / F.greatest(F.col("supply"), F.lit(1)), 2))
           .withColumn("surge", F.round(F.least(F.lit(2.5), F.greatest(F.lit(1.0), 1 + 0.15 * (F.col("ratio") - 1))), 2))
           .withColumn("level", F.when(F.col("ratio") >= ALERT_RATIO * 2, "critique")
                                 .when(F.col("ratio") >= ALERT_RATIO, "tendu")
                                 .otherwise("normal"))
           .withColumn("alert", F.col("ratio") >= ALERT_RATIO)
           .withColumn("message", F.when(F.col("alert"), F.concat(F.lit("Zone "), F.col("zone"), F.lit(" : "),
                                                                   F.col("demand").cast("string"), F.lit(" clients pour "),
                                                                   F.col("supply").cast("string"), F.lit(" taxi(s) libre(s)")))))


def to_topic(df, topic, name):
    out = (df.withColumn("timestamp", F.date_format(F.col("window.end"), "yyyy-MM-dd'T'HH:mm:ssXXX"))
             .drop("window")
             .select(F.col("zone").alias("key"), F.to_json(F.struct("*")).alias("value")))
    return (out.writeStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("topic", topic)
            .option("checkpointLocation", f"/tmp/checkpoints/{name}")
            .outputMode("update")
            .start())


q4 = to_topic(tension, "zone-alerts", "zone_alerts")

# Affichage console pour verifier
q3 = (client_stats.writeStream.format("console")
      .option("truncate", "false").outputMode("update").start())

print("Streaming lance. Spark UI : http://localhost:4040", flush=True)

try:                       # dans Jupyter, le noyau garde les requetes actives
    get_ipython()          # noqa: F821
except NameError:          # en ligne de commande, on attend indefiniment
    spark.streams.awaitAnyTermination()
# Pour arreter : for q in spark.streams.active: q.stop()
