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

### Semaine 2 — Mise en place de l'infrastructure et développement des composants Big Data

**Objectif :** mettre en place l'environnement distribué et préparer les différents composants du pipeline de traitement des données.

Cette phase est organisée autour de quatre responsabilités complémentaires.

#### MEMBER 1 — Ijlal Sellak : Infrastructure Big Data

**Composant principal : Docker, Kafka, Spark et HDFS**

Travaux réalisés :

- Mise en place de l'infrastructure avec Docker Compose.
- Configuration d'Apache Kafka en mode KRaft.
- Déploiement d'un broker Kafka.
- Création et test d'un topic Kafka.
- Mise en place de Hadoop HDFS avec un NameNode et deux DataNodes.
- Configuration du facteur de réplication HDFS à 2.
- Déploiement d'un Spark Master et de deux Spark Workers.
- Configuration du réseau Docker permettant la communication entre les services.
- Mise en place des volumes persistants pour les données.
- Vérification de l'état des conteneurs et des communications entre les composants.

**Tests de validation :**

- Vérification de la disponibilité du broker Kafka et test Producer/Consumer.
- Vérification des deux DataNodes et de la réplication des blocs HDFS.
- Vérification du Spark Master et de ses deux Workers.
- Tests de connectivité entre Spark, Kafka et HDFS.

**Résultat :** les composants de l'infrastructure ont été déployés et testés individuellement. L'intégration complète du pipeline reste à effectuer.

#### MEMBER 2 — Aya Sdour : Ingestion des données

**Composant principal : Python et Apache Kafka**

Travaux prévus dans cette phase :

- Préparation et organisation des données sources.
- Développement d'un producteur Kafka en Python.
- Préparation des événements au format JSON.
- Définition des champs nécessaires à la représentation des événements de transport.
- Envoi des événements vers le topic `supply_chain_events`.
- Vérification de la transmission et de la structure des messages.

**Résultat attendu :** disposer d'un flux d'événements JSON pouvant être consommé par le composant de traitement en streaming.

#### MEMBER 3 — Douae Oukaddi : Traitement des données en streaming

**Composant principal : Apache Spark Structured Streaming**

Travaux prévus dans cette phase :

- Développement du traitement Spark Structured Streaming.
- Définition du schéma des événements entrants.
- Lecture des messages depuis le topic Kafka.
- Parsing et nettoyage des données JSON.
- Gestion des données invalides ou manquantes.
- Écriture des données traitées au format Parquet dans HDFS.
- Configuration des checkpoints pour assurer la reprise du traitement.

**Répertoires de sortie prévus :**

- Données traitées : `/data/supply_chain/silver/`
- Checkpoints : `/checkpoints/supply_chain/`

**Résultat attendu :** mettre en place un traitement continu permettant de transformer les événements Kafka en données structurées stockées dans HDFS.

#### MEMBER 4 — Kawtar El-bay : Traitement Batch, SQL et documentation

**Composant principal : Apache Spark SQL**

Travaux prévus dans cette phase :

- Préparation des traitements batch sur les données historiques.
- Lecture des données stockées dans HDFS.
- Exploitation des fichiers Parquet avec Spark SQL.
- Réalisation de requêtes analytiques.
- Calcul des premiers indicateurs de performance (KPIs).
- Vérification de la cohérence des données traitées.
- Documentation des résultats et préparation des éléments du rapport.

**Résultat :** produire des indicateurs analytiques permettant d'étudier l'activité portuaire et de préparer les futures analyses prédictives.


### Semaine 3 — Préparation des données et développement des modèles prédictifs
Objectif : préparer les données pour le Machine Learning, développer et comparer plusieurs modèles de prédiction du risque de retard de livraison, puis préparer leur intégration dans le pipeline Big Data.

Cette phase est organisée autour de quatre responsabilités complémentaires.
#### MEMBER 1 — Ijlal Sellak : Data Quality, Data Processing et Spark SQL
Composant principal : Python, PySpark, Spark SQL et Parquet

Travaux réalisés :
- Chargement du dataset DataCo contenant 65 752 commandes et 15 colonnes.
- Définition et validation du schéma des données.
- Vérification des valeurs manquantes, doublons et incohérences temporelles.
- Nettoyage des données et conservation des valeurs de retard négatives justifiées.
- Exportation des données nettoyées au format Parquet avec compression Snappy.
- Développement de six analyses Spark SQL portant sur les retards, pays, régions, modes d'expédition, statuts de livraison et tendances mensuelles.
- Exportation des résultats analytiques au format CSV.
Résultats obtenus :
- 65 752 commandes conservées après nettoyage.
- Aucun doublon ni valeur manquante détecté.
- Six analyses Spark SQL réalisées.
- Taux global de risque de retard : 54,82 %.
Résultat : un dataset nettoyé, validé et structuré, accompagné d'indicateurs analytiques exploitables pour les étapes de Machine Learning.
#### MEMBER 2 — Kawtar El-bay : Feature Engineering et contrat ML
Composant principal : PySpark et Spark MLlib

Travaux réalisés :
- Définition du contrat de données pour les modèles prédictifs.
- Identification de la variable cible late_delivery_risk.
- Exclusion des variables susceptibles de provoquer une fuite de données (data leakage).
- Développement du script spark/jobs/02_features.py.
- Encodage des variables catégorielles avec StringIndexer et OneHotEncoder.
- Préparation des variables numériques et assemblage des caractéristiques avec VectorAssembler.
- Séparation des données en ensembles d'entraînement et de test.
- Sauvegarde du pipeline de transformation.
- Test de transformation d'un événement JSON simulant une entrée Kafka.
Résultats obtenus :
- Ensemble d'entraînement : 52 452 commandes (environ 80 %).
- Ensemble de test : 13 300 commandes (environ 20 %).
- Génération des vecteurs de caractéristiques destinés aux modèles Spark MLlib.
Résultat : un pipeline de Feature Engineering permettant de transformer les données nettoyées en caractéristiques exploitables par les algorithmes de Machine Learning.
#### MEMBER 3 — Aya Sdour : Entraînement et comparaison des modèles Machine Learning
Composant principal : Apache Spark MLlib

Travaux réalisés :
- Chargement et validation des ensembles d'entraînement et de test au format Parquet.
- Vérification de la variable cible et des vecteurs de 196 caractéristiques.
- Vérification de l'absence de chevauchement entre les commandes d'entraînement et de test.
- Développement et entraînement de trois modèles de classification supervisée :
  - Logistic Regression.
  - Random Forest.
  - Gradient-Boosted Trees (GBT).
- Évaluation des performances avec les métriques Accuracy, Precision, Recall, F1-score et AUC.
- Comparaison des performances et des coûts d'entraînement.
- Sélection du modèle Random Forest selon le protocole d'évaluation.
- Sauvegarde, rechargement et validation des modèles entraînés.
- Préparation des modèles pour leur future intégration dans le pipeline de prédiction en streaming.
##### Résultats obtenus :
- Trois modèles entraînés et comparés.
- Random Forest sélectionné pour son compromis entre F1-score et rappel de la classe positive.
- Modèles sauvegardés et testés sur des données prétraitées.
Résultat : une première chaîne prédictive fonctionnelle avec Spark MLlib, capable d'estimer le risque de retard de livraison à partir de données structurées.
#### MEMBER 4 — Douae Oukaddi : Évaluation des modèles et préparation de l'intégration
Composant principal : Spark MLlib et évaluation prédictive

Travaux réalisés :
- Analyse des performances des modèles de classification.
- Étude des matrices de confusion.
- Comparaison des prédictions et identification des erreurs de classification.
- Analyse du compromis entre faux positifs et faux négatifs.
- Vérification de la sauvegarde et du rechargement des modèles.
- Réalisation de tests d'inférence sur les données prétraitées.
- Préparation du contrat de sortie des prédictions pour la semaine 4.
- Définition des champs nécessaires à la traçabilité des prédictions.
- Identification des contraintes techniques liées à l'intégration en streaming.
Contrat de sortie prévu :
- order_id : identifiant de la commande.
- event_id : identifiant de l'événement.
- event_time : horodatage de l'événement.
- prediction : classe prédite (0 ou 1).
- probability_late : score estimé du risque de retard.
### Résultat : une évaluation comparative des modèles et une préparation du contrat d'inférence nécessaire à leur future connexion avec Kafka et PostgreSQL.
##### Bilan de la semaine 3
Cette troisième semaine a permis de passer de la préparation des données au développement d'une première solution prédictive.

Les principaux livrables comprennent un dataset nettoyé au format Parquet, un pipeline de Feature Engineering, trois modèles de classification entraînés, une comparaison de leurs performances et un contrat d'inférence.

Le modèle Random Forest a été retenu pour la suite du projet. L'intégration complète entre Kafka, le prétraitement, les modèles prédictifs, PostgreSQL et le dashboard reste à réaliser durant les prochaines phases. Une difficulté concernant des artefacts manquants du pipeline de prétraitement devra également être résolue avant la validation complète de l'inférence en streaming.

#### Contrat de données commun

Afin de garantir la compatibilité entre les différents composants, les événements utilisent une structure JSON commune :

```json
{
  "shipment_id": "SHP001",
  "event_time": "2026-10-30T10:30:00Z",
  "origin_country": "Morocco",
  "destination_country": "France",
  "transport_mode": "sea",
  "delay_hours": 12.5,
  "disruption_type": "port_congestion"
}
```

**Conventions communes :**

- Format des événements : JSON UTF-8.
- Identifiant unique : `shipment_id`.
- Horodatage : format ISO 8601 en UTC.
- Topic Kafka : `supply_chain_events`.
- Format de stockage : Parquet.
- Stockage des données traitées : HDFS.

**Livrable Semaine 2 :** infrastructure Big Data configurée, composants d'ingestion et de traitement préparés, premiers tests techniques et documentation de validation.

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

- Kawtar El-bay — MEMBER 4
- Aya Sdour — MEMBER 2
- Ijlal Sellak — MEMBER 1
- Douae Oukaddi — MEMBER 3

**Encadrante :** Pr. El Ghali Btihal

---

*Projet académique — Année universitaire 2026–2027.*

## Semaine 4 — Membre 2 — Aya Sdour : ingestion Kafka fiable

Le producteur DataCo existant conserve les champs consommés par Spark et ajoute validation JSON Schema, rejets sans données personnelles, confirmations de livraison, statistiques, retries bornés et arrêt contrôlé. Une infrastructure Kafka isolée permet les tests indépendants de l'orchestration partagée.

- [Installation, commandes CMD et tests](ingestion/WEEK4.md)
- [Contrat Kafka finalisé](docs/data_contract_member2.md)
- [Rapport et résultats semaine 4](docs/week4_member2_aya_sdour.md)
- [Preuves techniques](docs/evidence/week4_member2/)

Démonstration sans broker : `python -m ingestion.producer --input ingestion/fixtures/synthetic_events.csv --dry-run --rate 0 --max-events 4`.
