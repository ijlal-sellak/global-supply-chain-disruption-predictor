# Tâche Membre 2 -Kawtar El-bay - Feature Engineering (Semaine 3)

## Objectif
Préparer les données nettoyées (issues du Membre 1) pour l'entraînement des modèles Machine Learning. Ce module garantit l'absence de fuite de données (data leakage) et assure la compatibilité avec les événements Kafka.

## Fichiers livrés
- `docs/schema_contract_s3.md` : Contrat définissant les features, le label et les exclusions.
- `spark/jobs/02_features.py` : Script de préparation des données et de sauvegarde du PipelineModel.
- `spark/jobs/02b_kafka_test.py` : Script de validation de la compatibilité avec les données JSON de Kafka.

## Résultats de l'exécution
- **Volume traité** : 65 752 commandes (conformément au dataset DataCo).
- **Split Train/Test** : 52 452 lignes d'entraînement (80%) et 13 300 lignes de test (20%).
- **Anti-fuite** : Le split a été effectué sur les `order_id` uniques pour éviter qu'une commande ne soit à la fois dans le Train et le Test.
- **Test Kafka** : Validé avec succès. Le modèle transforme correctement un JSON brut en un vecteur de features (`SparseVector` à 196 dimensions).

## Comment exécuter les scripts
# 1. Lancer le Feature Engineering
python spark/jobs/02_features.py --input artifacts/processed/events_cleaned --out artifacts/processed

# 2. Lancer le test de compatibilité Kafka
python spark/jobs/02b_kafka_test.py