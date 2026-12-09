# Lakeflow Declarative Pipeline — cible semaines 3–4 du plan de certification
#
# Ce fichier est la version "pipeline déclaratif" des notebooks 01–03.
# Ne pas l'exécuter en semaine 2 : commencer par les notebooks, puis convertir
# ici quand les tables bronze/silver/gold tournent déjà.
# Dans Databricks : créer un pipeline Lakeflow, ajouter ce fichier, choisir
# le catalogue Unity Catalog et lancer en mode "Triggered" (ou "Continuous"
# quand le GTFS-realtime sera branché).

import dlt
from pyspark.sql.functions import col

CATALOG = "workspace"
BRONZE = "stm_bronze"
SILVER = "stm_silver"
GOLD = "stm_gold"


@dlt.table(
    name=f"{CATALOG}.{SILVER}.trips",
    comment="Voyages STM nettoyés, dédupliqués",
)
@dlt.expect("trip_id_non_nul", "trip_id IS NOT NULL")
@dlt.expect("route_id_non_nul", "route_id IS NOT NULL")
def trips_silver():
    return (
        dlt.read(f"{CATALOG}.{BRONZE}.trips")
        .select(
            col("trip_id").cast("string"),
            col("route_id").cast("string"),
            col("service_id").cast("string"),
            col("trip_headsign").cast("string"),
            col("direction_id").cast("int"),
        )
        .dropDuplicates(["trip_id"])
    )


@dlt.table(
    name=f"{CATALOG}.{SILVER}.stop_times",
    comment="Horaires d'arrêt nettoyés, heures converties en secondes depuis minuit",
)
@dlt.expect("trip_id_non_nul", "trip_id IS NOT NULL")
@dlt.expect("arrivee_avant_depart", "arrival_sec <= departure_sec")
def stop_times_silver():
    from pyspark.sql.functions import expr

    return (
        dlt.read(f"{CATALOG}.{BRONZE}.stop_times")
        .select(
            col("trip_id").cast("string"),
            col("stop_id").cast("string"),
            col("stop_sequence").cast("int"),
            col("arrival_time").cast("string"),
            col("departure_time").cast("string"),
        )
        .withColumn(
            "arrival_sec",
            expr("split(arrival_time, ':')[0] * 3600 + split(arrival_time, ':')[1] * 60 + split(arrival_time, ':')[2]"),
        )
        .withColumn(
            "departure_sec",
            expr("split(departure_time, ':')[0] * 3600 + split(departure_time, ':')[1] * 60 + split(departure_time, ':')[2]"),
        )
        .dropDuplicates(["trip_id", "stop_sequence"])
    )


@dlt.table(
    name=f"{CATALOG}.{GOLD}.fait_ponctualite",
    comment="Fait : une ligne par (voyage, arrêt), heures planifiées ; le retard réel viendra du GTFS-realtime",
)
def fait_ponctualite():
    return (
        dlt.read(f"{CATALOG}.{SILVER}.stop_times")
        .join(dlt.read(f"{CATALOG}.{SILVER}.trips"), "trip_id")
        .select(
            col("trip_id"),
            col("route_id"),
            col("stop_id").alias("station_id"),
            col("stop_sequence"),
            col("arrival_sec").alias("arrivee_planifiee_sec"),
            col("departure_sec").alias("depart_planifie_sec"),
        )
    )
