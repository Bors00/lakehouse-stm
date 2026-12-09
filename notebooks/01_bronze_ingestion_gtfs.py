# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze : ingestion GTFS STM avec Auto Loader
# MAGIC
# MAGIC - Source : fichiers GTFS statiques de la STM, téléchargés depuis donnees.montreal.ca (voir `data_sources.md`).
# MAGIC - Un dossier d'arrivée par fichier GTFS, une table bronze Delta par fichier.
# MAGIC - Auto Loader détecte les nouveaux fichiers déposés dans le volume et les ingère en streaming.
# MAGIC - Prérequis : un volume Unity Catalog, ex. `/Volumes/<catalog>/<schema>/stm_bronze_landing/`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Paramètres — à adapter à ton workspace Free Edition

# COMMAND ----------

CATALOG = "workspace"          # ton catalogue Unity Catalog
SCHEMA = "stm_bronze"          # schéma bronze
LANDING_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/landing"   # zip GTFS décompressé ici, un sous-dossier par fichier
CHECKPOINT_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/_checkpoints"

# Fichiers GTFS standard de la STM (noms exacts dans le zip)
GTFS_FILES = {
    "stops": "stops.txt",
    "routes": "routes.txt",
    "trips": "trips.txt",
    "stop_times": "stop_times.txt",
    "calendar": "calendar.txt",
    "calendar_dates": "calendar_dates.txt",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Fonction d'ingestion générique (une table bronze par fichier)

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, input_file_name

def ingest_gtfs(table: str, filename: str):
    """Ingère un fichier GTFS en bronze Delta via Auto Loader (CSV, header, schema inference)."""
    source_path = f"{LANDING_ROOT}/{table}/"
    checkpoint = f"{CHECKPOINT_ROOT}/{table}"
    target = f"{CATALOG}.{SCHEMA}.{table}"

    (spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .option("cloudFiles.schemaLocation", checkpoint)
        .load(source_path)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", input_file_name())
        .writeStream
        .format("delta")
        .option("checkpointLocation", checkpoint)
        .outputMode("append")
        .toTable(target))

    print(f"Bronze OK : {target}  <-  {source_path}{filename}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Lancer l'ingestion pour chaque fichier GTFS
# MAGIC
# MAGIC Dépose d'abord le contenu du zip GTFS décompressé dans le volume `landing/`,
# MAGIC un sous-dossier par fichier (`landing/stops/stops.txt`, `landing/routes/routes.txt`, ...),
# MAGIC puis exécute cette cellule. Les streams tournent en continu : tout nouveau fichier
# MAGIC déposé dans `landing/` est ingéré automatiquement.

# COMMAND ----------

for table, filename in GTFS_FILES.items():
    ingest_gtfs(table, filename)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Contrôle rapide — lignes ingérées par table bronze

# COMMAND ----------

for table in GTFS_FILES:
    n = spark.table(f"{CATALOG}.{SCHEMA}.{table}").count()
    print(f"{table}: {n} lignes")
