# Projet 1 — Lakehouse STM : ponctualité des bus et du métro à Montréal


## Objectif métier

Mesurer la ponctualité réelle du réseau STM par ligne, station et heure de pointe, et identifier les lignes les plus irrégulières. Une question qu'un gestionnaire d'opérations se pose vraiment.

## Données (publiques, gratuites, licence CC-BY)

- **GTFS statique STM** (horaires planifiés, trajets, arrêts) — portail Données Montréal, recherche `GTFS` + tag `STM` :
  <https://donnees.montreal.ca/dataset/?_organization_limit=0&license_id=cc-by&_res_format_limit=0&_groups_limit=0&res_format=GTFS&tags=STM>
- **GTFS-realtime STM** (positions des bus) — même portail, à ajouter ultérieurement pour comparer planifié vs réel.
- Fichiers GTFS standard utilisés : `stops.txt`, `routes.txt`, `trips.txt`, `stop_times.txt`, `calendar.txt`, `calendar_dates.txt`.

## Architecture medallion

```
GTFS (zip) → bronze (Auto Loader, fichiers bruts en Delta)
           → silver (tables nettoyées : trips, stop_times, véhicules + contrôles qualité)
           → gold (modèle en étoile : fait_ponctualite, dim_ligne SCD2, dim_station, dim_temps)
           → Power BI (ponctualité par ligne, carte des retards par station, pics par heure)
```

- **Bronze** : `notebooks/01_bronze_ingestion_gtfs.py` — ingestion Auto Loader, un dossier par fichier GTFS.
- **Silver** : `notebooks/02_silver_nettoyage.py` — jointures trips/stop_times, déduplication, types, contrôles qualité (clés non nulles, horaires cohérents).
- **Gold** : `notebooks/03_gold_ponctualite.py` — modèle en étoile ; `dim_ligne` en **SCD2** (MERGE Delta : quand une ligne change de tracé ou de nom, l'historique est conservé).
- **Pipeline déclaratif** : `pipelines/ponctualite_pipeline.py` — cible des semaines 3–4 du plan de certification (Lakeflow). Commencer par les notebooks en semaine 2, convertir ensuite.
- **Rapport Power BI** : à brancher sur les tables gold (voir `powerbi/` dans le README du repo final).

## Stack

Databricks Free Edition (serverless, Unity Catalog), PySpark, Delta Lake, Lakeflow Jobs pour l'orchestration, Power BI Desktop (gratuit).

## Arborescence du repo GitHub à créer

```
lakehouse-stm/
├── README.md
├── .gitignore
├── notebooks/
│   ├── 01_bronze_ingestion_gtfs.py
│   ├── 02_silver_nettoyage.py
│   └── 03_gold_ponctualite.py
├── pipelines/
│   └── ponctualite_pipeline.py
├── data_sources.md
└── docs/
    └── modele_donnees.md        # à rédiger en semaine 3 (schéma étoile + règles SCD2)
```


