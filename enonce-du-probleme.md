# Projet Lakehouse STM — Énoncé du problème

## 1. Contexte

La Société de transport de Montréal (STM) exploite un réseau d'autobus et de métro qui dessert
l'île de Montréal. Elle publie ses horaires planifiés au format GTFS (*General Transit Feed
Specification*), le standard ouvert de description des réseaux de transport en commun. Ces données
décrivent l'offre théorique du réseau : lignes, arrêts, voyages, horaires de passage et calendrier
de service. Le flux courant couvre la période du 24 août 2026 au 3 janvier 2027.

Aujourd'hui, cette offre planifiée est difficile à exploiter directement : elle est diffusée sous
forme de fichiers plats multiples et volumineux, sans modèle analytique centralisé et sans
indicateurs consolidés sur la fréquence et la couverture du réseau. Toute analyse de la qualité de
l'offre exige donc un travail préalable de collecte, de structuration et de modélisation.

## 2. Problématique

Comment construire une plateforme analytique fiable et reproductible qui transforme les horaires
planifiés de la STM en indicateurs exploitables sur la qualité de l'offre de transport — fréquence,
couverture et régularité théorique — afin d'identifier les lignes, les zones et les périodes où
l'offre est la plus dense et celles où elle présente des lacunes ?

## 3. Objectifs

- Ingérer et historiser les données GTFS dans un lakehouse, selon une architecture médaillon
  (bronze → silver → gold).
- Modéliser les données en schéma en étoile, avec gestion des évolutions de l'offre en SCD de
  type 2.
- Produire des indicateurs sur l'offre planifiée : fréquence par ligne et par arrêt, couverture
  horaire, temps de trajet planifié, variation selon le jour de la semaine et la période de la
  journée.
- Automatiser le pipeline de bout en bout (Lakeflow Jobs / Declarative Pipelines) avec des
  contrôles de qualité des données à chaque étape.
- Restituer les résultats dans un tableau de bord Power BI à destination d'un public non
  technique.

## 4. Périmètre

**Inclus (v1) :**

- Horaires planifiés GTFS statiques, autobus et métro.
- Période couverte par le flux courant (24 août 2026 – 3 janvier 2027).
- Indicateurs portant sur l'offre planifiée uniquement.

**Exclus (v1) :**

- Données temps réel (GTFS-Realtime) : l'écart entre l'horaire prévu et le passage réel fera
  l'objet d'une phase ultérieure, si la source est accessible.
- Données de fréquentation et d'achalandage.
- Données tarifaires et financières.

## 5. Données sources

- **Source :** Données Montréal / STM — jeu « Horaires planifiés et trajets des bus et du métro ».
- **Format :** archive GTFS (fichiers `stops`, `routes`, `trips`, `stop_times`, `calendar`,
  `calendar_dates`, `shapes`, `feed_info`).
- **Période de validité :** 24 août 2026 – 3 janvier 2027.
- **Mode d'obtention :** téléchargement direct de l'archive officielle (le portail Données Montréal
  retourne une erreur 403 dans certains navigateurs ; le lien direct du fichier fonctionne).

## 6. Approche technique

- **Bronze :** ingestion brute des fichiers GTFS (Auto Loader / Lakeflow Connect), historisation
  sans transformation.
- **Silver :** nettoyage, typage, déduplication, clés de jointure, historisation SCD2.
- **Gold :** modèles agrégés en schéma en étoile et tables d'indicateurs.
- **Orchestration :** Lakeflow Jobs ; contrôles de qualité en SQL à chaque couche.
- **Versionnement :** code versionné sur GitHub ; **restitution :** Power BI.

## 7. Livrables

- Lakehouse fonctionnel sur Databricks (Free Edition) avec tables bronze, silver et gold
  documentées.
- Pipeline déclaratif versionné sur GitHub (`lakehouse-stm`).
- Tableau de bord Power BI répondant aux questions de la problématique.
- Documentation : README, dictionnaire de données, présent énoncé du problème.

## 8. Critères de succès

- Ingestion complète du flux sans perte de lignes (contrôle de volumétrie bronze vs source).
- Indicateurs reproductibles d'un chargement à l'autre.
- Tableau de bord permettant de comparer la fréquence planifiée par ligne, par station et par
  plage horaire.
- Projet terminé avant le 22 décembre 2026.

## 9. Contraintes et risques

- Les données sont planifiées uniquement : la v1 ne mesure pas la ponctualité réelle (écart
  prévu / réel), qui exige le temps réel.
- Période de validité du flux limitée (fin le 3 janvier 2027) : toute extension exige un nouveau
  flux.
- Environnement gratuit (Databricks Free Edition) : capacités de calcul et de stockage limitées.
- Qualité variable des données sources (valeurs manquantes, arrêts sans coordonnées, horaires
  irréguliers) : des contrôles de qualité sont prévus à chaque couche.
