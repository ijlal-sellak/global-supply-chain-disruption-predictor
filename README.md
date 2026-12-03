# Global Supply Chain Disruption Predictor

### Big Data & Machine Learning | Supply Chain Analytics

![Version](https://img.shields.io/badge/Version-v0.9-blue)
![Phase](https://img.shields.io/badge/Phase-Week%206-orange)
![Status](https://img.shields.io/badge/Status-Integration%20in%20progress-yellow)
![Python](https://img.shields.io/badge/Python-3-blue)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-orange)
![Docker](https://img.shields.io/badge/Docker-Compose-blue)

## 1. Présentation du projet

Global Supply Chain Disruption Predictor est une plateforme Big Data
et Machine Learning destinée à analyser les données de la chaîne
logistique, détecter les risques de perturbation et prédire les
retards de livraison.

Le projet repose sur une architecture distribuée permettant
l'ingestion, le stockage, le traitement et l'analyse des données,
ainsi que la visualisation des indicateurs et des prédictions.

## 2. Objectifs

- Collecter et ingérer les événements logistiques.
- Assurer la qualité et la fiabilité des données.
- Stocker les données dans un environnement distribué.
- Réaliser des traitements Batch et Streaming.
- Identifier les facteurs de risque logistique.
- Prédire les risques de retard de livraison.
- Visualiser les indicateurs et les résultats prédictifs.
- Garantir la disponibilité et la résilience de l'infrastructure.

## 3. Architecture du Pipeline Big Data

![Pipeline Big Data — Vue simplifiée](Pipeline%20Big%20Data%20_%20Vue%20simplifi%C3%A9e.png)

### Flux de traitement

```mermaid
flowchart LR
    A[DataCo Dataset] --> B[Kafka Producer]
    B --> C[Apache Kafka]
    C --> D[Spark Structured Streaming]
    A --> E[Hadoop HDFS]
    E --> F[Spark Batch]
    D --> G[Feature Engineering]
    F --> G
    G --> H[Machine Learning]
    H --> I[PostgreSQL]
    I --> J[Dashboard]
```

### Principales couches

| Couche | Technologie | Fonction |
|---|---|---|
| Infrastructure | Docker Compose | Orchestration des services |
| Ingestion | Apache Kafka | Collecte des événements |
| Stockage | Hadoop HDFS | Stockage distribué |
| Batch Processing | Spark SQL | Analyse historique |
| Stream Processing | Spark Structured Streaming | Traitement des flux |
| Machine Learning | Spark MLlib | Prédiction des risques |
| Persistance | PostgreSQL | Stockage des résultats |
| Visualisation | Dashboard | Indicateurs et prédictions |

## 4. Dataset

Le projet exploite le dataset DataCo Supply Chain, contenant
des informations relatives aux commandes, aux produits,
aux clients, aux expéditions et aux délais de livraison.

Les données sont utilisées pour :

- L'analyse des performances logistiques.
- L'identification des retards.
- La construction des indicateurs métier.
- L'entraînement des modèles prédictifs.
- La simulation des flux événementiels.

## 5. Structure du projet

```text
global-supply-chain-disruption-predictor/
│
├── infra/              # Infrastructure et orchestration Docker
├── ingestion/          # Production et ingestion Kafka
├── batch/              # Traitements Batch
├── streaming/          # Traitements Streaming
├── spark/              # Composants Spark
├── ml/                 # Machine Learning
├── dashboard/          # Visualisation des résultats
├── db/                 # Persistance des données
├── sql/                # Scripts SQL
├── tests/              # Tests et validation
├── reports/            # Rapports et résultats
├── docs/               # Documentation et livrables
│
├── .env.example        # Configuration de référence
├── .gitignore          # Exclusions Git
└── README.md           # Documentation principale
```

## 6. Technologies utilisées

| Technologie | Utilisation |
|---|---|
| Python | Développement et analyse des données |
| Apache Kafka | Ingestion événementielle |
| Apache Spark | Traitement distribué |
| Spark SQL | Traitements Batch |
| Spark Structured Streaming | Traitement des flux |
| Hadoop HDFS | Stockage distribué |
| Spark MLlib | Machine Learning |
| PostgreSQL | Persistance des résultats |
| Docker Compose | Orchestration |
| PowerShell | Automatisation et validation |
| Git & GitHub | Versionnement et collaboration |

## 7. Équipe et répartition des responsabilités

Projet académique réalisé dans le cadre du module
**Big Data Plateformes & Big Data Analytics**,
à l'École des Sciences de l'Information (ESI), Rabat.

| Membre | Responsable | Domaine |
|---|---|---|
| Member 1 | Ijlal Sellak | Infrastructure & Orchestration |
| Member 2 | Aya Sdour | Data Ingestion & Kafka |
| Member 3 | Douae Oukaddi | Spark Batch & Streaming |
| Member 4 | Kawtar El-bay | Machine Learning & Dashboard |

**Encadrante :** Pr. El Ghali Btihal

## 8. Statut général du projet

**Version cible :** v0.9

**Phase actuelle :** Intégration, stabilisation et validation collective.

Les contributions individuelles sont développées et documentées
séparément avant leur intégration dans le pipeline global.

### Avancement par membre

| Membre | Module | Statut individuel | Intégration globale |
|---|---|---|---|
| Member 1 — Ijlal Sellak | Infrastructure & Orchestration | DONE | À valider |
| Member 2 — Aya Sdour | Data Ingestion & Kafka | DONE | À valider |
| Member 3 — Douae Oukaddi | Spark Batch & Streaming | DONE | À valider |
| Member 4 — Kawtar El-bay | Machine Learning & Dashboard | DONE | À valider |

### Avancement par composant

| Composant | Responsable | Statut |
|---|---|---|
| Infrastructure Docker | Member 1 | DONE |
| Orchestration des services | Member 1 | DONE |
| Automatisation et monitoring | Member 1 | DONE |
| Tests de résilience de référence | Member 1 | DONE |
| Ingestion des données Kafka | Member 2 | DONE |
| Validation des événements | Member 2 | DONE |
| Traitements Batch | Member 3 | DONE |
| Traitements Streaming | Member 3 | DONE |
| Feature Engineering | Member 3 / Member 4 | À valider collectivement |
| Modèles de prédiction | Member 4 | DONE |
| Persistance des résultats | Member 4 | DONE |
| Dashboard analytique | Member 4 | DONE |
| Intégration de bout en bout | Tous les membres | IN PROGRESS |
| Validation finale | Tous les membres | PENDING |

### Légende

- DONE : contribution individuelle terminée.
- IN PROGRESS : travail collectif en cours.
- PENDING : validation ou tâche restante.

Le statut DONE ne signifie pas que l'ensemble du pipeline
a déjà été validé de bout en bout.

## 9. Contributions des membres

### Member 1 — Infrastructure & Orchestration

**Responsable :** Ijlal Sellak

- Déploiement de l'infrastructure Docker.
- Configuration de HDFS, Kafka, Spark et PostgreSQL.
- Gestion des réseaux, volumes et dépendances.
- Automatisation du démarrage et de l'arrêt.
- Monitoring des ressources.
- Validation fonctionnelle des services.
- Tests de résilience et de persistance.
- Documentation des procédures de déploiement et de récupération.

Résultats de la campagne de référence :

| Indicateur | Résultat |
|---|---|
| Services opérationnels | 8/8 |
| Smoke Tests | 8/8 PASS |
| Scénarios automatisés de résilience | 5/5 PASS |
| DataNodes actifs | 2 |
| Spark Workers actifs | 2 |

La reproductibilité des arrêts contrôlés reste à confirmer.

Documentation :

- [Infrastructure](infra/)
- [Documentation Week 6](docs/week6/member1/)
- [Guide de déploiement](docs/week6/member1/deployment_guide.md)
- [Rapport final](docs/week6/member1/final_report.md)

### Member 2 — Data Ingestion & Kafka

**Responsable :** Aya Sdour

- Préparation des événements logistiques.
- Développement du producteur Kafka.
- Validation des événements avec JSON Schema.
- Gestion des événements invalides.
- Gestion des confirmations de livraison.
- Gestion des retries et des erreurs.
- Tests de fiabilité et de performance de l'ingestion.

Documentation :

- [Module Ingestion](ingestion/)
- [Installation et tests Week 4](ingestion/WEEK4.md)
- [Contrat Kafka](docs/data_contract_member2.md)
- [Rapport Week 4](docs/week4_member2_aya_sdour.md)
- [Preuves techniques](docs/evidence/week4_member2/)
- [Documentation Week 6](docs/week6/member2/)

### Member 3 — Spark Batch & Streaming

**Responsable :** Douae Oukaddi

- Traitement distribué des données.
- Analyse historique avec Spark SQL.
- Traitement des événements Kafka avec Spark Structured Streaming.
- Nettoyage et transformation des données.
- Calcul des indicateurs métier.
- Préparation des données pour le Machine Learning.
- Optimisation des traitements Spark.

Documentation :

- [Module Batch](batch/)
- [Module Streaming](streaming/)
- [Composants Spark](spark/)

### Member 4 — Machine Learning & Dashboard

**Responsable :** Kawtar El-bay

- Préparation des variables prédictives.
- Entraînement des modèles de Machine Learning.
- Évaluation des performances prédictives.
- Prédiction des risques de retard.
- Persistance des résultats dans PostgreSQL.
- Développement des indicateurs métier.
- Visualisation des résultats dans le dashboard.

Documentation :

- [Module Machine Learning](ml/)
- [Dashboard](dashboard/)
- [Base de données](db/)
- [Scripts SQL](sql/)

## 10. Infrastructure technique

L'environnement local repose sur huit services Docker.

| Service | Fonction |
|---|---|
| HDFS NameNode | Gestion du système de fichiers distribué |
| HDFS DataNode 1 | Stockage des données |
| HDFS DataNode 2 | Stockage et réplication |
| Kafka | Ingestion événementielle |
| Spark Master | Gestion du cluster Spark |
| Spark Worker 1 | Exécution distribuée |
| Spark Worker 2 | Exécution distribuée |
| PostgreSQL | Persistance des résultats |

![Architecture de l'infrastructure](docs/week6/member1/figures/01_infrastructure_architecture.png)

## 11. Installation et démarrage

### Prérequis

- Git
- Docker Desktop
- Docker Compose
- Python
- PowerShell

### Cloner le repository

```cmd
git clone https://github.com/ijlal-sellak/global-supply-chain-disruption-predictor.git
cd global-supply-chain-disruption-predictor
```

### Configurer l'environnement

```cmd
if not exist .env copy .env.example .env
notepad .env
```

Configurer les variables nécessaires avant le démarrage.

### Installer l'infrastructure

Après intégration des scripts d'automatisation Week 6 :

```cmd
infra\scripts\setup.bat
```

### Démarrer les services

```cmd
infra\scripts\start.bat
```

### Vérifier leur disponibilité

```cmd
infra\scripts\status.bat
```

### Exécuter les tests fonctionnels

```cmd
powershell -NoProfile -ExecutionPolicy Bypass -File infra\scripts\smoke_test.ps1
```

### Arrêter les services

```cmd
infra\scripts\stop.bat
```

Les volumes persistants sont conservés lors de l'arrêt.

## 12. Interfaces et accès

| Service | Adresse |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| Spark Master | http://localhost:8080 |
| Spark Master API | http://localhost:8080/json/ |
| Kafka externe | localhost:9094 |
| PostgreSQL | 127.0.0.1:5433 |

## 13. Intégration collective

L'intégration finale vise à assurer la communication entre
les différents modules développés par les quatre membres.

### Checklist d'intégration

- [x] Développement individuel de l'infrastructure.
- [x] Développement individuel de l'ingestion Kafka.
- [x] Développement individuel des traitements Spark.
- [x] Développement individuel du module Machine Learning.
- [x] Développement individuel du dashboard.
- [ ] Validation du contrat entre Kafka et Spark.
- [ ] Validation des données entre Spark et Machine Learning.
- [ ] Validation de la persistance des prédictions.
- [ ] Connexion complète du dashboard aux résultats.
- [ ] Exécution du pipeline de bout en bout.
- [ ] Validation de la reprise Streaming avec checkpoints.
- [ ] Tests de performance sous charge.
- [ ] Installation indépendante depuis un nouveau clone.
- [ ] Validation finale de la version v0.9.

## 14. Roadmap

| Phase | Description | Statut |
|---|---|---|
| Semaine 1 | Initialisation et architecture | DONE |
| Développement individuel | Implémentation des différents modules | DONE |
| Semaine 6 | Stabilisation et optimisation | À finaliser |
| Intégration collective | Connexion des modules | IN PROGRESS |
| Validation globale | Tests de bout en bout | PENDING |
| Livraison finale | Documentation et démonstration | PENDING |

## 15. Documentation

Les rapports, résultats expérimentaux, guides techniques
et preuves de validation sont disponibles dans :

- [Documentation générale](docs/)
- [Rapports](reports/)
- [Tests](tests/)
- [Livrables Week 6](docs/week6/)

## 16. Sécurité et bonnes pratiques

- Ne jamais publier le fichier `.env`.
- Ne jamais publier les mots de passe ou clés d'accès.
- Utiliser `.env.example` comme modèle de configuration.
- Préserver les volumes persistants.
- Ne pas utiliser `docker compose down -v` sans sauvegarde.
- Développer les contributions dans des branches dédiées.
- Vérifier les modifications avant leur intégration dans `main`.
- Documenter les résultats et les limites des validations.

## 17. Perspectives

- Finalisation de l'intégration des modules.
- Validation complète du pipeline Big Data.
- Optimisation des performances.
- Amélioration de la fiabilité des traitements.
- Validation des prédictions et des indicateurs métier.
- Préparation de la démonstration finale.

---


**École des Sciences de l'Information — ESI Rabat**

**Module :** Big Data Plateformes & Big Data Analytics

**Encadrante :** Pr. El Ghali Btihal

**Année universitaire :** 2026–2027
