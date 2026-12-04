# Rapport Semaine 4 - Membre 3 kawtar el-bay  (Streaming ML)

**Nom :** Kawtar El-bay 
**Branche :** `feature/week4-streaming-inference`

## 1. Objectif de la mission
L'objectif de cette semaine est d'intégrer le modèle de Machine Learning (entraîné en Semaine 3) dans un flux de traitement en temps réel. Il s'agit de lire les événements de commandes depuis Kafka, d'appliquer le modèle pour prédire le risque de retard, et de préparer les résultats pour leur stockage dans PostgreSQL (géré par le Membre 4).

## 2. Responsabilités et Rôle
Mes responsabilités principales pour cette étape sont :
- **Chargement unique du modèle :** S'assurer que le `PipelineModel` (incluant les transformations) est chargé une seule fois au démarrage du job.
- **Parsing Kafka :** Définir et appliquer le schéma JSON explicite pour convertir les messages bruts de Kafka en DataFrame Spark.
- **Inférence (Scoring) :** Appliquer la fonction `transform()` du modèle via `foreachBatch` pour scorer les événements en continu.
- **Extraction du risque :** Convertir le vecteur de probabilité généré par Spark ML en une valeur numérique simple (`risk_score`).
- **Idempotence et Reprise :** Configurer un `checkpointLocation` persistant pour éviter de retraiter les mêmes messages en cas de redémarrage.

## 3. Technologies utilisées
- **PySpark (Spark Structured Streaming) :** Pour la lecture en continu depuis Kafka et l'application du modèle ML.
- **Kafka :** En tant que source de données temps réel (topic `supply_chain_events`).
- **Spark ML (PipelineModel & LogisticRegressionModel) :** Pour le chargement des modèles d'inférence pré-entraînés.
- **PostgreSQL (via JDBC) :** Pour l'écriture des résultats.

## 4. Fichiers ajoutés et détaillés
- `streaming/schema.py` : Contient le `StructType` nécessaire pour décoder les messages JSON de Kafka.
- `streaming/score_stream.py` : Script principal d'inférence en streaming. Il charge les deux modèles (Features et ML), lit Kafka, applique `foreachBatch` et prépare l'écriture JDBC.
- `spark/jobs/03_train.py` : Script d'entraînement et de sauvegarde du modèle de classification (Régression Logistique) utilisé pour l'inférence.
- `tests/test_scoring_local.py` : Script de test unitaire validant que le modèle charge correctement et génère des prédictions en mode Batch.

## 5. Problèmes rencontrés et solutions
- **Avertissement de sécurité Windows (Pare-feu) :** Autorisation accordée pour les réseaux privés (nécessaire pour que Spark communique avec le driver local).
- **Format de la probabilité Spark ML :** La colonne `probability` renvoyée par Spark est un vecteur. J'ai implémenté une UDF pour extraire spécifiquement l'index 1 (probabilité de retard), stockée dans `risk_score`.
- **Conflit de colonne lors du test local :** Résolu en lisant les données brutes (`events_cleaned`) au lieu des données déjà transformées.

## 6. Livrables
- Le script d'inférence temps réel `streaming/score_stream.py` prêt à être déployé sur le cluster Docker.
- Le script d'entraînement `spark/jobs/03_train.py` et le modèle ML sauvegardé.
- Le script de test local prouvant que le modèle prédit correctement (résultats visibles dans la console).
- Le code poussé sur la branche Git dédiée.
