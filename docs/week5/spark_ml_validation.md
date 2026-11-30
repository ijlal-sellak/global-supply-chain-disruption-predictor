# Validation Spark ML - Semaine 5 (Membre 3:kawtar el-bay)

## 1. Objectif
Connecter le flux Kafka au modèle de Machine Learning, garantir la qualité des données (quarantaine), et archiver les résultats pour l'analyse.

## 2. Contrat de données et Parsing
- Lecture du topic : `supply_chain_week5_test`.
- Application stricte du `EVENT_SCHEMA` défini par le Membre 2.
- Les événements sans `order_id` sont redirigés vers un dossier de quarantaine (`artifacts/hdfs_simulation/quarantine`).

## 3. Pipeline ML et Sorties
- Chargement de `pipeline_features_model` (M2) et `logistic_regression_model` (M3).
- Colonnes de sortie produites : `event_id`, `order_id`, `predicted_late`, `risk_score`, `predicted_at`, `model_version`.
- Aucune fuite de cible : les colonnes `delay_hours` sont ignorées lors du `transform`.

## 4. Gestion des erreurs et Reprise (Checkpoint)
- Un checkpoint Spark est configuré dans `artifacts/checkpoints/week5`.
- La logique `foreachBatch` garantit que chaque lot est traité de manière atomique.

## 5. Résultats
- [À compléter lors du test E2E avec l'infrastructure de M1]