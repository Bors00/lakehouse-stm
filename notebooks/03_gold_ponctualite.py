# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold : modèle en étoile + SCD2 sur dim_ligne
# MAGIC
# MAGIC - `fait_ponctualite` : une ligne par (voyage, arrêt) avec les heures planifiées.
# MAGIC   Quand le GTFS-realtime sera branché, on y ajoutera `arrival_reel_sec` et `retard_sec`.
# MAGIC - `dim_ligne` en **SCD2** : si une ligne change de nom ou de tracé, l'ancienne version
# MAGIC   est fermée (`valide_jusqu_a`, `actif = false`) et une nouvelle version est créée —
# MAGIC   l'historique est conservé. Implémenté avec un MERGE Delta.
# MAGIC - `dim_station`, `dim_temps` : dimensions simples.

# COMMAND ----------

CATALOG = "workspace"
SILVER = "stm_silver"
GOLD = "stm_gold"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Dimensions simples

# COMMAND ----------

from pyspark.sql.functions import col, current_date, lit, when

dim_station = (spark.table(f"{CATALOG}.{SILVER}.stops")
    .select(
        col("stop_id").alias("station_id"),
        col("stop_name").alias("nom_station"),
        col("stop_lat").alias("latitude"),
        col("stop_lon").alias("longitude"),
    ))

dim_temps = (spark.table(f"{CATALOG}.{SILVER}.stop_times")
    .select(col("arrival_sec"))
    .distinct()
    .withColumn("heure", (col("arrival_sec") / 3600).cast("int"))
    .withColumn("heure_pointe", when(col("heure").isin(7, 8, 16, 17), lit(True)).otherwise(lit(False)))
    .select("heure", "heure_pointe")
    .distinct())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. dim_ligne en SCD2 (MERGE Delta)
# MAGIC
# MAGIC Clé naturelle : `route_id`. Clé de substitution : `ligne_sk`.
# MAGIC À chaque exécution : les lignes dont le nom a changé sont fermées, les nouvelles sont insérées.

# COMMAND ----------

from delta.tables import DeltaTable

# Version entrante (aujourd'hui) depuis silver
lignes_source = (spark.table(f"{CATALOG}.{SILVER}.routes")
    .select(
        col("route_id"),
        col("route_short_name").alias("nom_court"),
        col("route_long_name").alias("nom_long"),
    ))

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{GOLD}.dim_ligne (
  ligne_sk BIGINT GENERATED ALWAYS AS IDENTITY,
  route_id STRING,
  nom_court STRING,
  nom_long STRING,
  valide_depuis DATE,
  valide_jusqu_a DATE,
  actif BOOLEAN
) USING DELTA
""")

dim_ligne = DeltaTable.forName(spark, f"{CATALOG}.{GOLD}.dim_ligne")

# Fermer les versions actives dont le nom a changé
(dim_ligne.alias("cible")
    .merge(
        lignes_source.alias("source"),
        "cible.route_id = source.route_id AND cible.actif = true")
    .whenMatchedUpdate(
        condition="cible.nom_court <> source.nom_court OR cible.nom_long <> source.nom_long",
        set={"actif": "false", "valide_jusqu_a": "current_date()"})
    .execute())

# Insérer les lignes nouvelles ou modifiées comme nouvelles versions actives
nouvelles = lignes_source.join(
    dim_ligne.toDF().filter("actif = true").select("route_id", "nom_court", "nom_long"),
    ["route_id", "nom_court", "nom_long"], "left_anti"
).withColumn("valide_depuis", current_date()
).withColumn("valide_jusqu_a", lit(None).cast("date")
).withColumn("actif", lit(True))

(nouvelles.write.format("delta").mode("append")
    .saveAsTable(f"{CATALOG}.{GOLD}.dim_ligne"))
print(f"dim_ligne : {nouvelles.count()} nouvelle(s) version(s) insérée(s)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Fait ponctualité (planifié ; le réel viendra du GTFS-realtime)

# COMMAND ----------

fait = (spark.table(f"{CATALOG}.{SILVER}.stop_times")
    .join(spark.table(f"{CATALOG}.{SILVER}.trips"), "trip_id")
    .join(dim_ligne.toDF().filter("actif = true").select("route_id", "ligne_sk"), "route_id")
    .select(
        col("trip_id"),
        col("ligne_sk"),
        col("stop_id").alias("station_id"),
        col("stop_sequence"),
        col("arrival_sec").alias("arrivee_planifiee_sec"),
        col("departure_sec").alias("depart_planifie_sec"),
        (col("arrival_sec") / 3600).cast("int").alias("heure"),
    ))

(fait.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{GOLD}.fait_ponctualite"))
print(f"fait_ponctualite : {fait.count()} lignes")

(dim_station.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{GOLD}.dim_station"))
(dim_temps.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{GOLD}.dim_temps"))
print("Gold OK : fait_ponctualite, dim_ligne (SCD2), dim_station, dim_temps")
