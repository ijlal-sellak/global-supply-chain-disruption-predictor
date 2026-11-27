# Global Supply Chain Disruption Predictor

### Big Data & Machine Learning | Supply Chain Analytics

## Architecture du Pipeline Big Data

![Pipeline Big Data — Vue simplifiée](Pipeline%20Big%20Data%20_%20Vue%20simplifi%C3%A9e.png)

## **Statut :** Livrable Semaine 1 - DONE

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
