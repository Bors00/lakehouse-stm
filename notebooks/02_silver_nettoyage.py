# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver : nettoyage GTFS + contrôles qualité
# MAGIC
# MAGIC - Lit les tables bronze, nettoie les types, déduplique, joint `trips` et `stop_times`.
# MAGIC - Chaque contrôle qualité qui échoue est compté et journalisé ; un contrôle bloquant
# MAGIC   (clé nulle) fait échouer le notebook pour que le job Lakeflow alerte.
# MAGIC - Sorties : `silver.trips`, `silver.stop_times`, `silver.routes`, `silver.stops`.

# COMMAND ----------

CATALOG = "workspace"
BRONZE = "stm_bronze"
SILVER = "stm_silver"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Lecture bronze + typage

# COMMAND ----------

from pyspark.sql.functions import col, to_timestamp, trim, upper

stops = (spark.table(f"{CATALOG}.{BRONZE}.stops")
    .select(
        col("stop_id").cast("string"),
        col("stop_name").cast("string"),
        col("stop_lat").cast("double"),
        col("stop_lon").cast("double"),
    )
    .dropDuplicates(["stop_id"]))

routes = (spark.table(f"{CATALOG}.{BRONZE}.routes")
    .select(
        col("route_id").cast("string"),
        col("route_short_name").cast("string"),
        col("route_long_name").cast("string"),
        col("route_type").cast("int"),
    )
    .dropDuplicates(["route_id"]))

trips = (spark.table(f"{CATALOG}.{BRONZE}.trips")
    .select(
        col("trip_id").cast("string"),
        col("route_id").cast("string"),
        col("service_id").cast("string"),
        col("trip_headsign").cast("string"),
        col("direction_id").cast("int"),
    )
    .dropDuplicates(["trip_id"]))

# stop_times : les heures GTFS peuvent dépasser 24:00 (ex. 25:30:00) — on les garde en texte
# ici et on les convertit en secondes depuis minuit pour les calculs de ponctualité.
from pyspark.sql.functions import split, expr

stop_times = (spark.table(f"{CATALOG}.{BRONZE}.stop_times")
    .select(
        col("trip_id").cast("string"),
        col("stop_id").cast("string"),
        col("stop_sequence").cast("int"),
        col("arrival_time").cast("string"),
        col("departure_time").cast("string"),
    )
    .withColumn("arrival_sec",
        expr("split(arrival_time, ':')[0] * 3600 + split(arrival_time, ':')[1] * 60 + split(arrival_time, ':')[2]"))
    .withColumn("departure_sec",
        expr("split(departure_time, ':')[0] * 3600 + split(departure_time, ':')[1] * 60 + split(departure_time, ':')[2]"))
    .dropDuplicates(["trip_id", "stop_sequence"]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Contrôles qualité (comptés, puis bloquants si clé nulle)

# COMMAND ----------

checks = {
    "stops.sans_stop_id": stops.filter(col("stop_id").isNull()).count(),
    "routes.sans_route_id": routes.filter(col("route_id").isNull()).count(),
    "trips.sans_trip_id": trips.filter(col("trip_id").isNull()).count(),
    "stop_times.sans_trip_id": stop_times.filter(col("trip_id").isNull()).count(),
    "stop_times.arrivee_apres_depart": stop_times.filter(col("arrival_sec") > col("departure_sec")).count(),
    "stop_times.arret_inconnu": stop_times.join(stops, "stop_id", "left_anti").count(),
    "trips.ligne_inconnue": trips.join(routes, "route_id", "left_anti").count(),
}
for name, n in checks.items():
    print(f"{name}: {n}")

blocking = [k for k in checks if "sans_" in k and checks[k] > 0]
assert not blocking, f"Contrôles bloquants en échec : {blocking}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Écriture silver (Delta, écrasement complet à chaque exécution — données de référence)

# COMMAND ----------

for name, df in [("stops", stops), ("routes", routes), ("trips", trips), ("stop_times", stop_times)]:
    (df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{CATALOG}.{SILVER}.{name}"))
    print(f"Silver OK : {CATALOG}.{SILVER}.{name} ({df.count()} lignes)")
