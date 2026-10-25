# Global Supply Chain Disruption Predictor

Pipeline Big Data de bout en bout pour la prédiction des perturbations de la chaîne logistique mondiale.

## Architecture du Pipeline Big Data

![Pipeline Big Data — Vue simplifiée](Pipeline%20Big%20Data%20_%20Vue%20simplifi%C3%A9e.png)

## **Statut :**
  - Livrable Semaine 1 - En cours

## Structure du projet
- infra/ : Configuration Docker Compose (Spark, HDFS, Kafka)
- ingestion/ : Scripts de production d'événements (Kafka)
- batch/ : Jobs Spark SQL (analyses historiques)
- streaming/ : Jobs Spark Structured Streaming (prédictions en temps réel)
- ml/ : Entraînement et évaluation des modèles Spark ML
- dashboard/ : Interface de restitution (Bonus)
- docs/ : Documentation et preuves d'exécution
