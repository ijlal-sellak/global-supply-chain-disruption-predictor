# Global Supply Chain Disruption Predictor

### Big Data & Machine Learning | Supply Chain Analytics

## Présentation du projet

**Global Supply Chain Disruption Predictor** est un projet Big Data visant à développer une solution distribuée pour l'analyse des activités portuaires et la prédiction des risques de perturbation des chaînes logistiques internationales.

Le projet repose sur une architecture combinant **Apache Spark, Hadoop HDFS, Apache Kafka et Spark MLlib** afin d'assurer l'ingestion, le stockage, le traitement et l'analyse des données à grande échelle.

L'objectif principal est d'anticiper les baisses inhabituelles d'activité portuaire à partir de données historiques, à l'aide de modèles de Machine Learning.

## Architecture du pipeline Big Data

![Architecture du pipeline Big Data](Pipeline%20Big%20Data%20_%20Vue%20simplifi%C3%A9e.png)

Le pipeline s'articule autour de plusieurs composants :

- **Apache Kafka :** ingestion et transmission des événements portuaires.
- **Hadoop HDFS :** stockage distribué des données.
- **Apache Spark :** traitement des données en mode batch et streaming.
- **Spark MLlib :** entraînement et évaluation des modèles prédictifs.
- **Dashboard :** visualisation des indicateurs et des résultats de prédiction.

## Avancement du projet

### Semaine 1 — Préparation et mise en place de l'environnement

**Statut : Livrable soumis**

Cette première phase a porté sur la définition du périmètre du projet et la préparation de son environnement technique.

**Travaux réalisés :**
- Définition de la problématique et des objectifs du projet.
- Identification des sources de données potentielles.
- Conception de l'architecture du pipeline Big Data.
- Création et organisation du dépôt GitHub.
- Préparation de l'arborescence du projet.
- Initialisation des fichiers de configuration Docker Compose.
- Préparation de l'environnement Spark, HDFS et Kafka.

**Livrable Semaine 1 :** Rapport de préparation et documentation technique soumis.

Les étapes de déploiement, de validation de l'infrastructure et de développement du pipeline seront documentées au fur et à mesure de leur réalisation.

## Structure du projet

```text
global-supply-chain-disruption-predictor/
│
├── infra/          # Infrastructure Docker, Spark, HDFS et Kafka
├── ingestion/      # Production et ingestion des événements Kafka
├── batch/          # Traitements historiques avec Spark SQL
├── streaming/      # Traitements avec Spark Structured Streaming
├── ml/             # Entraînement et évaluation des modèles ML
├── dashboard/      # Visualisation des indicateurs et prédictions
├── docs/           # Documentation technique et livrables
│
├── .env.example    # Exemple de configuration
├── .gitignore      # Exclusions Git
└── README.md       # Documentation principale
```

## Technologies utilisées

| Technologie | Rôle |
|---|---|
| Python | Développement des scripts et traitements |
| Apache Kafka | Ingestion des événements |
| Apache Spark | Traitement distribué |
| Hadoop HDFS | Stockage distribué |
| Spark MLlib | Machine Learning |
| Docker Compose | Orchestration des services |
| Git & GitHub | Versionnement et collaboration |

## Équipe du projet

Projet académique réalisé dans le cadre du module **Big Data Plateformes & Big Data Analytics**, à l'École des Sciences de l'Information (ESI), Rabat.

**Membres de l'équipe :**
- Kawtar El-bay - MEMBER 4
- Aya Sdour - MEMBER 2
- Ijlal Sellak - MEMBER 1
- Douae Oukaddi - MEMBER 3

**Encadrante :** Pr. El Ghali Btihal

---

*Projet académique — Année universitaire 2026–2027.*
