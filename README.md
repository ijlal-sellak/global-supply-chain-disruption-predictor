<p align="center">
  <img src="docs/assets/hero-banner.svg" alt="Global Supply Chain Disruption Predictor : porte-conteneurs, portique et camion au quai" width="100%">
</p>

<div align="center">

# 🚢 Global Supply Chain Disruption Predictor

### *Anticiper la perturbation avant qu'elle n'atteigne le quai.*

**Big Data · Machine Learning · Supply Chain Analytics**

![Version](https://img.shields.io/badge/Version-v0.9-0b2545?style=for-the-badge)
![Phase](https://img.shields.io/badge/Phase-Week%206-e8702a?style=for-the-badge)
![Status](https://img.shields.io/badge/Status-Integration%20in%20progress-f2c14e?style=for-the-badge)

![Python](https://img.shields.io/badge/Python-3-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-Streaming-231F20?logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Hadoop](https://img.shields.io/badge/Hadoop-HDFS-66CCFF?logo=apachehadoop&logoColor=black)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Persistence-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

[Vision](#-la-vision) · [Architecture](#-architecture-du-pipeline) · [Démarrage](#-démarrage-rapide) · [Équipe](#-léquipage) · [Avancement](#-tableau-de-bord-du-projet) · [Roadmap](#-feuille-de-route)

</div>

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 🌍 La vision

> Un porte-conteneurs bloqué, un entrepôt saturé, une commande qui part en retard : chaque perturbation laisse des traces dans les données **avant** de devenir visible.

**Global Supply Chain Disruption Predictor** est une plateforme Big Data et Machine Learning qui transforme les données logistiques en **signaux d'alerte exploitables**. Elle ingère des événements en temps réel, les traite à grande échelle et prédit les risques de retard de livraison, pour aider à décider **avant** que la perturbation ne se produise.

<table>
<tr>
<td align="center" width="25%"><img src="docs/assets/icon-ingestion.svg" width="72" alt="Ingérer"><br><b>Ingérer</b><br><sub>les événements logistiques en continu</sub></td>
<td align="center" width="25%"><img src="docs/assets/icon-gear.svg" width="72" alt="Traiter"><br><b>Traiter</b><br><sub>en batch et en streaming</sub></td>
<td align="center" width="25%"><img src="docs/assets/icon-ml.svg" width="72" alt="Prédire"><br><b>Prédire</b><br><sub>les risques de retard</sub></td>
<td align="center" width="25%"><img src="docs/assets/icon-chart.svg" width="72" alt="Visualiser"><br><b>Visualiser</b><br><sub>indicateurs et prédictions</sub></td>
</tr>
</table>

### 🎯 Objectifs

| | Objectif |
|---|---|
| 📥 | Collecter et ingérer les événements logistiques |
| ✅ | Assurer la qualité et la fiabilité des données |
| 🗄️ | Stocker les données dans un environnement distribué |
| 🔁 | Réaliser des traitements Batch et Streaming |
| 🔍 | Identifier les facteurs de risque logistique |
| ⏱️ | Prédire les risques de retard de livraison |
| 📈 | Visualiser les indicateurs et les résultats prédictifs |
| 🛡️ | Garantir la disponibilité et la résilience de l'infrastructure |

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 🧭 Architecture du pipeline

![Pipeline Big Data — Vue simplifiée](Pipeline%20Big%20Data%20_%20Vue%20simplifi%C3%A9e.png)

### Le voyage d'une commande, du dataset au dashboard

<p align="center">
  <img src="docs/assets/pipeline-route.svg" alt="Route du pipeline : DataCo, Kafka Producer, Kafka, Spark Streaming, HDFS, Spark Batch, Feature Engineering, Spark MLlib, PostgreSQL, Dashboard" width="100%">
</p>

```mermaid
flowchart LR
    A[(📦 DataCo Dataset)] --> B[🛫 Kafka Producer]
    B --> C{{📡 Apache Kafka}}
    C --> D[⚡ Spark Structured Streaming]
    A --> E[(🗄️ Hadoop HDFS)]
    E --> F[🧮 Spark Batch]
    D --> G[🧪 Feature Engineering]
    F --> G
    G --> H[🧠 Spark MLlib]
    H --> I[(🐘 PostgreSQL)]
    I --> J[📊 Dashboard]

    classDef src fill:#0b2545,color:#fff,stroke:#e8702a;
    classDef proc fill:#e8702a,color:#fff,stroke:#0b2545;
    classDef out fill:#f2c14e,color:#0b2545,stroke:#0b2545;
    class A,E,I src;
    class B,C,D,F,G,H proc;
    class J out;
```

### Les couches de la plateforme

| Couche | Technologie | Rôle |
|---|---|---|
| 🏗️ Infrastructure | Docker Compose | Orchestration des services |
| 📡 Ingestion | Apache Kafka | Collecte des événements |
| 🗄️ Stockage | Hadoop HDFS | Stockage distribué |
| 🧮 Batch Processing | Spark SQL | Analyse historique |
| ⚡ Stream Processing | Spark Structured Streaming | Traitement des flux |
| 🧠 Machine Learning | Spark MLlib | Prédiction des risques |
| 🐘 Persistance | PostgreSQL | Stockage des résultats |
| 📊 Visualisation | Dashboard | Indicateurs et prédictions |

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 📦 Le dataset

Le projet exploite le **DataCo Supply Chain Dataset** : commandes, produits, clients, expéditions et délais de livraison.

```text
 Commandes ─┐
 Produits ──┤
 Clients ───┼──►  Analyse des performances · Détection des retards
 Expéditions┤     Indicateurs métier · Entraînement ML
 Délais ────┘     Simulation des flux événementiels
```

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 🗂️ Structure du projet

```text
global-supply-chain-disruption-predictor/
│
├── 🏗️ infra/        Infrastructure et orchestration Docker
├── 📡 ingestion/    Production et ingestion Kafka
├── 🧮 batch/        Traitements Batch
├── ⚡ streaming/    Traitements Streaming
├── ✨ spark/        Composants Spark
├── 🧠 ml/           Machine Learning
├── 📊 dashboard/    Visualisation des résultats
├── 🐘 db/           Persistance des données
├── 🧾 sql/          Scripts SQL
├── 🧪 tests/        Tests et validation
├── 📑 reports/      Rapports et résultats
├── 📚 docs/         Documentation et livrables
│
├── .env.example     Configuration de référence
├── .gitignore       Exclusions Git
└── README.md        Documentation principale
```

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 🛠️ Stack technique

| Technologie | Utilisation |
|---|---|
| ![](https://img.shields.io/badge/-Python-3776AB?logo=python&logoColor=white) | Développement et analyse des données |
| ![](https://img.shields.io/badge/-Apache%20Kafka-231F20?logo=apachekafka&logoColor=white) | Ingestion événementielle |
| ![](https://img.shields.io/badge/-Apache%20Spark-E25A1C?logo=apachespark&logoColor=white) | Traitement distribué (SQL, Structured Streaming, MLlib) |
| ![](https://img.shields.io/badge/-Hadoop%20HDFS-66CCFF?logo=apachehadoop&logoColor=black) | Stockage distribué |
| ![](https://img.shields.io/badge/-PostgreSQL-4169E1?logo=postgresql&logoColor=white) | Persistance des résultats |
| ![](https://img.shields.io/badge/-Docker%20Compose-2496ED?logo=docker&logoColor=white) | Orchestration |
| ![](https://img.shields.io/badge/-PowerShell-5391FE?logo=powershell&logoColor=white) | Automatisation et validation |
| ![](https://img.shields.io/badge/-Git%20%26%20GitHub-181717?logo=github&logoColor=white) | Versionnement et collaboration |

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 👩‍✈️ L'équipage

Projet académique du module **Big Data Plateformes & Big Data Analytics**, **École des Sciences de l'Information (ESI), Rabat**.

<table>
<tr>
<td align="center" width="25%"><img src="docs/assets/icon-infrastructure.svg" width="88" alt=""><br><b>Ijlal Sellak</b><br><sub>Member 1</sub><br>Infrastructure &amp; Orchestration</td>
<td align="center" width="25%"><img src="docs/assets/icon-ingestion.svg" width="88" alt=""><br><b>Aya Sdour</b><br><sub>Member 2</sub><br>Data Ingestion &amp; Kafka</td>
<td align="center" width="25%"><img src="docs/assets/icon-processing.svg" width="88" alt=""><br><b>Douae Oukaddi</b><br><sub>Member 3</sub><br>Spark Batch &amp; Streaming</td>
<td align="center" width="25%"><img src="docs/assets/icon-ml.svg" width="88" alt=""><br><b>Kawtar El-bay</b><br><sub>Member 4</sub><br>Machine Learning &amp; Dashboard</td>
</tr>
</table>

<p align="center"><b>Encadrante :</b> Pr. El Ghali Btihal</p>

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 🚦 Tableau de bord du projet

**Version cible :** `v0.9` · **Phase actuelle :** intégration, stabilisation et validation collective.

> ℹ️ Chaque contribution est développée et documentée séparément avant son intégration. **DONE ne signifie pas** que le pipeline a déjà été validé de bout en bout.

### Par membre

| Membre | Module | Individuel | Intégration |
|---|---|:---:|:---:|
| Ijlal Sellak | Infrastructure & Orchestration | 🟢 DONE | 🟡 À valider |
| Aya Sdour | Data Ingestion & Kafka | 🟢 DONE | 🟡 À valider |
| Douae Oukaddi | Spark Batch & Streaming | 🟢 DONE | 🟡 À valider |
| Kawtar El-bay | Machine Learning & Dashboard | 🟢 DONE | 🟡 À valider |

### Par composant

| Composant | Responsable | Statut |
|---|---|:---:|
| Infrastructure Docker | Member 1 | 🟢 DONE |
| Orchestration des services | Member 1 | 🟢 DONE |
| Automatisation et monitoring | Member 1 | 🟢 DONE |
| Tests de résilience de référence | Member 1 | 🟢 DONE |
| Ingestion des données Kafka | Member 2 | 🟢 DONE |
| Validation des événements | Member 2 | 🟢 DONE |
| Traitements Batch | Member 3 | 🟢 DONE |
| Traitements Streaming | Member 3 | 🟢 DONE |
| Feature Engineering | Member 3 / Member 4 | 🟡 À valider collectivement |
| Modèles de prédiction | Member 4 | 🟢 DONE |
| Persistance des résultats | Member 4 | 🟢 DONE |
| Dashboard analytique | Member 4 | 🟢 DONE |
| Intégration de bout en bout | Tous | 🔵 IN PROGRESS |
| Validation finale | Tous | ⚪ PENDING |

<sub>🟢 DONE : contribution individuelle terminée · 🔵 IN PROGRESS : travail collectif en cours · 🟡 À valider · ⚪ PENDING : tâche restante</sub>

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 🧩 Contributions

<details>
<summary><b>🏗️ Member 1 — Infrastructure & Orchestration · Ijlal Sellak</b></summary>

<br>

- Déploiement de l'infrastructure Docker
- Configuration de HDFS, Kafka, Spark et PostgreSQL
- Gestion des réseaux, volumes et dépendances
- Automatisation du démarrage et de l'arrêt
- Monitoring des ressources
- Validation fonctionnelle des services
- Tests de résilience et de persistance
- Documentation des procédures de déploiement et de récupération

**Campagne de référence**

| Indicateur | Résultat |
|---|---|
| Services opérationnels | **8/8** |
| Smoke Tests | **8/8 PASS** |
| Scénarios automatisés de résilience | **5/5 PASS** |
| DataNodes actifs | **2** |
| Spark Workers actifs | **2** |

> ⚠️ La reproductibilité des arrêts contrôlés reste à confirmer.

📎 [Infrastructure](infra/) · [Documentation Week 6](docs/week6/member1/) · [Guide de déploiement](docs/week6/member1/deployment_guide.md) · [Rapport final](docs/week6/member1/final_report.md)

</details>

<details>
<summary><b>📡 Member 2 — Data Ingestion & Kafka · Aya Sdour</b></summary>

<br>

- Préparation des événements logistiques
- Développement du producteur Kafka
- Validation des événements avec JSON Schema
- Gestion des événements invalides
- Gestion des confirmations de livraison
- Gestion des retries et des erreurs
- Tests de fiabilité et de performance de l'ingestion

📎 [Module Ingestion](ingestion/) · [Installation et tests Week 4](ingestion/WEEK4.md) · [Contrat Kafka](docs/data_contract_member2.md) · [Rapport Week 4](docs/week4_member2_aya_sdour.md) · [Preuves techniques](docs/evidence/week4_member2/) · [Documentation Week 6](docs/week6/member2/)

</details>

<details>
<summary><b>⚡ Member 3 — Spark Batch & Streaming · Douae Oukaddi</b></summary>

<br>

- Traitement distribué des données
- Analyse historique avec Spark SQL
- Traitement des événements Kafka avec Spark Structured Streaming
- Nettoyage et transformation des données
- Calcul des indicateurs métier
- Préparation des données pour le Machine Learning
- Optimisation des traitements Spark

📎 [Module Batch](batch/) · [Module Streaming](streaming/) · [Composants Spark](spark/)

</details>

<details>
<summary><b>🧠 Member 4 — Machine Learning & Dashboard · Kawtar El-bay</b></summary>

<br>

- Préparation des variables prédictives
- Entraînement des modèles de Machine Learning
- Évaluation des performances prédictives
- Prédiction des risques de retard
- Persistance des résultats dans PostgreSQL
- Développement des indicateurs métier
- Visualisation des résultats dans le dashboard

📎 [Module Machine Learning](ml/) · [Dashboard](dashboard/) · [Base de données](db/) · [Scripts SQL](sql/)

</details>

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 🏭 Infrastructure technique

Huit services Docker composent l'environnement local.

```mermaid
flowchart TB
    subgraph HDFS[🗄️ Hadoop HDFS]
        NN[NameNode] --- DN1[DataNode 1]
        NN --- DN2[DataNode 2]
    end
    subgraph SPARK[⚡ Apache Spark]
        SM[Spark Master] --- SW1[Worker 1]
        SM --- SW2[Worker 2]
    end
    K{{📡 Kafka}} --> SPARK
    HDFS <--> SPARK
    SPARK --> PG[(🐘 PostgreSQL)]
```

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

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 🚀 Démarrage rapide

**Prérequis :** Git · Docker Desktop · Docker Compose · Python · PowerShell

```cmd
:: 1. Cloner le dépôt
git clone https://github.com/ijlal-sellak/global-supply-chain-disruption-predictor.git
cd global-supply-chain-disruption-predictor

:: 2. Configurer l'environnement
if not exist .env copy .env.example .env
notepad .env

:: 3. Installer l'infrastructure (après intégration des scripts Week 6)
infra\scripts\setup.bat

:: 4. Démarrer les services
infra\scripts\start.bat

:: 5. Vérifier leur disponibilité
infra\scripts\status.bat

:: 6. Lancer les tests fonctionnels
powershell -NoProfile -ExecutionPolicy Bypass -File infra\scripts\smoke_test.ps1

:: 7. Arrêter les services (les volumes persistants sont conservés)
infra\scripts\stop.bat
```

### 🔌 Interfaces

| Service | Adresse |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| Spark Master | http://localhost:8080 |
| Spark Master API | http://localhost:8080/json/ |
| Kafka externe | `localhost:9094` |
| PostgreSQL | `127.0.0.1:5433` |

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 🔗 Intégration collective

L'objectif : faire communiquer les quatre modules comme une seule chaîne logistique de données.

- [x] Développement individuel de l'infrastructure
- [x] Développement individuel de l'ingestion Kafka
- [x] Développement individuel des traitements Spark
- [x] Développement individuel du module Machine Learning
- [x] Développement individuel du dashboard
- [ ] Validation du contrat entre Kafka et Spark
- [ ] Validation des données entre Spark et Machine Learning
- [ ] Validation de la persistance des prédictions
- [ ] Connexion complète du dashboard aux résultats
- [ ] Exécution du pipeline de bout en bout
- [ ] Validation de la reprise Streaming avec checkpoints
- [ ] Tests de performance sous charge
- [ ] Installation indépendante depuis un nouveau clone
- [ ] Validation finale de la version v0.9

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 🗺️ Feuille de route

```text
 Semaine 1        Dév. individuel     Semaine 6         Intégration       Validation        Livraison
 ●───────────────●───────────────────◐─────────────────◐─────────────────○─────────────────○
 Architecture     Modules              Stabilisation     Connexion         Tests de          Documentation
 DONE             DONE                 À finaliser       IN PROGRESS       bout en bout      & démonstration
                                                                           PENDING           PENDING
```

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 📚 Documentation

| | |
|---|---|
| 📚 [Documentation générale](docs/) | 📑 [Rapports](reports/) |
| 🧪 [Tests](tests/) | 📦 [Livrables Week 6](docs/week6/) |

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 🔐 Sécurité et bonnes pratiques

> [!WARNING]
> Ne jamais publier le fichier `.env`, ni aucun mot de passe ou clé d'accès.
> Ne pas lancer `docker compose down -v` sans sauvegarde : cette commande supprime les volumes persistants.

- Utiliser `.env.example` comme modèle de configuration
- Préserver les volumes persistants
- Développer dans des branches dédiées et vérifier avant d'intégrer dans `main`
- Documenter les résultats **et** les limites des validations

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

## 🔭 Perspectives

- Finaliser l'intégration des modules
- Valider complètement le pipeline Big Data
- Optimiser les performances et la fiabilité des traitements
- Valider les prédictions et les indicateurs métier
- Préparer la démonstration finale

<p align="center"><img src="docs/assets/divider.svg" alt="" width="100%"></p>

<div align="center">

**🎓 École des Sciences de l'Information — ESI Rabat**

Big Data Plateformes & Big Data Analytics · Encadrante : Pr. El Ghali Btihal · 2026–2027

<sub>Fait avec ☕, Spark et beaucoup de conteneurs.</sub>

</div>
