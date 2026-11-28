# Week 6 — Infrastructure Service Matrix

## Global Supply Chain Disruption Predictor

**Responsable :** Ijlal SELLAK — Membre 1  
**Rôle :** Infrastructure & Orchestration  
**Date :** 28 novembre 2026  
**Branche :** `feature/member1-week6`  
**Version cible :** v0.9

---

## 1. Architecture générale

L'infrastructure repose sur huit services Docker interconnectés à travers le réseau `bigdata-network`.

Cette architecture assure l'ingestion des événements, le stockage distribué, l'exécution des traitements Big Data et la persistance relationnelle des résultats.

![Architecture de l'infrastructure](figures/01_infrastructure_architecture.png)

*Figure 1 — Architecture logique de l'infrastructure Big Data.*

## 2. Matrice des services

| Service | Image Docker | Fonction |
|---|---|---|
| `namenode` | `bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8` | Gestion des métadonnées HDFS |
| `datanode1` | `bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8` | Stockage distribué |
| `datanode2` | `bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8` | Stockage et réplication |
| `kafka` | `bitnamilegacy/kafka:3.6` | Ingestion événementielle |
| `spark-master` | `supply-chain-spark:3.5` | Orchestration des traitements |
| `spark-worker-1` | `bitnamilegacy/spark:3.5` | Exécution distribuée |
| `spark-worker-2` | `bitnamilegacy/spark:3.5` | Exécution distribuée |
| `postgres` | `postgres:16` | Persistance relationnelle |

### 2.1. Noms des conteneurs

| Service Docker Compose | Nom du conteneur |
|---|---|
| `namenode` | `hdfs-namenode` |
| `datanode1` | `hdfs-datanode-1` |
| `datanode2` | `hdfs-datanode-2` |
| `kafka` | `kafka` |
| `spark-master` | `spark-master` |
| `spark-worker-1` | `spark-worker-1` |
| `spark-worker-2` | `spark-worker-2` |
| `postgres` | `supply-chain-postgres` |

La distinction entre le nom du service Docker Compose et le nom du conteneur facilite l'utilisation des commandes d'administration et de diagnostic.

## 3. Ports et accès

### 3.1. Matrice des ports

| Service | Port interne | Port hôte |
|---|---:|---|
| NameNode RPC | 9000 | 9000 |
| NameNode UI | 9870 | 9870 |
| DataNode UI | 9864 | Non publié |
| Kafka interne | 9092 | Non publié |
| Kafka Controller | 9093 | Non publié |
| Kafka externe | 9094 | 9094 |
| Spark Master RPC | 7077 | 7077 |
| Spark Master UI | 8080 | 8080 |
| Spark Worker UI | 8081 | Non publié |
| PostgreSQL | 5432 | 5433 |

### 3.2. Accès depuis la machine hôte

| Composant | Adresse |
|---|---|
| Interface HDFS NameNode | http://localhost:9870 |
| Interface Spark Master | http://localhost:8080 |
| API d'état Spark | http://localhost:8080/json/ |
| NameNode RPC | `localhost:9000` |
| Kafka externe | `localhost:9094` |
| Spark Master RPC | `spark://localhost:7077` |
| PostgreSQL | `127.0.0.1:5433` |

PostgreSQL est accessible depuis la machine hôte sur `127.0.0.1:5433`.

Les ports non publiés restent accessibles aux services appartenant au réseau Docker commun.

## 4. Interfaces de communication

### 4.1. Communications internes

| Source | Destination | Adresse interne |
|---|---|---|
| Spark | Kafka | `kafka:9092` |
| Spark | PostgreSQL | `postgres:5432` |
| Spark | HDFS | `hdfs://namenode:9000` |
| Spark Workers | Spark Master | `spark://spark-master:7077` |
| HDFS DataNodes | NameNode | `namenode:9000` |

### 4.2. Configuration réseau

| Paramètre | Configuration |
|---|---|
| Nom logique du réseau | `bigdata-network` |
| Type de réseau | Bridge |
| Résolution des services | DNS interne Docker |
| Communication interne | Noms des services Docker Compose |

L'utilisation des noms des services évite de dépendre des adresses IP dynamiques attribuées aux conteneurs.

### 4.3. Configuration Kafka

Kafka utilise deux interfaces de communication distinctes.

| Interface | Adresse | Utilisation |
|---|---|---|
| INTERNAL | `kafka:9092` | Communications entre conteneurs |
| EXTERNAL | `localhost:9094` | Communications depuis la machine hôte |
| CONTROLLER | Port 9093 | Coordination interne KRaft |

Cette séparation permet aux applications internes et externes d'utiliser une adresse adaptée à leur environnement d'exécution.

## 5. Volumes persistants

| Volume | Service | Point de montage |
|---|---|---|
| `namenode_data` | NameNode | `/hadoop/dfs/name` |
| `datanode1_data` | DataNode 1 | `/hadoop/dfs/data` |
| `datanode2_data` | DataNode 2 | `/hadoop/dfs/data` |
| `kafka_data` | Kafka | `/bitnami/kafka` |
| `postgres_data` | PostgreSQL | `/var/lib/postgresql/data` |

### 5.1. Rôle des volumes

- `namenode_data` : conservation des métadonnées HDFS.
- `datanode1_data` : conservation des blocs stockés sur le premier DataNode.
- `datanode2_data` : conservation des blocs stockés sur le deuxième DataNode.
- `kafka_data` : conservation des données persistantes du broker Kafka.
- `postgres_data` : conservation des données relationnelles PostgreSQL.

Les volumes permettent de conserver les données lors de l'arrêt et du redémarrage des conteneurs.

### 5.2. Précautions

- Ne pas supprimer les volumes persistants.
- Ne pas reformater le NameNode.
- Ne pas exécuter `docker compose down -v` sans sauvegarde et autorisation.
- Préserver les données des semaines précédentes.
- Vérifier la persistance après chaque intervention importante.

## 6. Dépendances

### 6.1. Matrice des dépendances

| Service | Dépendance | Condition |
|---|---|---|
| DataNode 1 | NameNode | Service démarré et précondition HTTP |
| DataNode 2 | NameNode | Service démarré et précondition HTTP |
| Spark Worker 1 | Spark Master | `service_healthy` |
| Spark Worker 2 | Spark Master | `service_healthy` |
| NameNode | Aucune dépendance Compose | Initialisation autonome |
| Spark Master | Aucune dépendance Compose déclarée | Initialisation autonome |
| Kafka | Aucune dépendance Compose | Mode KRaft |
| PostgreSQL | Aucune dépendance Compose | Initialisation autonome |

Les dépendances applicatives entre Spark, Kafka, HDFS et PostgreSQL sont vérifiées par les contrôles fonctionnels et les tests de connectivité.

### 6.2. Ordre logique de démarrage

1. Initialisation des services principaux.
2. Disponibilité du NameNode.
3. Enregistrement des DataNodes auprès du NameNode.
4. Disponibilité du Spark Master.
5. Enregistrement des Spark Workers.
6. Vérification de la disponibilité de Kafka et PostgreSQL.
7. Validation fonctionnelle de l'infrastructure.

Cet ordre représente les dépendances logiques. Les services indépendants peuvent démarrer en parallèle.

Le script `start.bat` centralise le démarrage et attend la disponibilité des services grâce à l'option Docker Compose `--wait`.

## 7. Healthchecks et validation fonctionnelle

### 7.1. Matrice des contrôles

| Service | Vérification |
|---|---|
| NameNode | Healthcheck de l'image et vérification HDFS |
| DataNode 1 | Healthcheck de l'image et enregistrement HDFS |
| DataNode 2 | Healthcheck de l'image et enregistrement HDFS |
| Kafka | `kafka-broker-api-versions.sh` |
| Spark Master | Connexion TCP sur `spark-master:7077` |
| Spark Worker 1 | Présence du processus JVM Worker |
| Spark Worker 2 | Présence du processus JVM Worker |
| PostgreSQL | `pg_isready` |

### 7.2. Amélioration des contrôles Spark Worker

Le contrôle de santé des Spark Workers a été amélioré pendant la semaine 6.

La nouvelle vérification repose sur deux conditions :

- La présence d'un processus Java réel.
- L'exécution de la classe `org.apache.spark.deploy.worker.Worker`.

Cette modification réduit le risque de faux positifs liés à la simple présence du nom de la classe dans une commande.

### 7.3. Validation fonctionnelle complémentaire

Le Smoke Test V2 complète les healthchecks avec huit contrôles :

| Contrôle | Fonction |
|---|---|
| Configuration Docker Compose | Vérification de la validité de la configuration |
| Disponibilité des conteneurs | Vérification des huit services |
| DataNodes actifs | Vérification du cluster HDFS |
| Lecture et écriture HDFS | Validation fonctionnelle du stockage |
| Disponibilité Kafka | Vérification du broker et du topic de test |
| Spark Workers actifs | Vérification de la capacité du cluster |
| PostgreSQL | Exécution d'une requête SQL |
| Connectivité interne | Vérification des communications Spark vers Kafka et PostgreSQL |

Un conteneur considéré comme Healthy n'est pas nécessairement suffisant pour garantir le fonctionnement complet du pipeline métier.

Le Smoke Test fournit donc une validation complémentaire de l'infrastructure.

## 8. Variables d'environnement

### 8.1. Matrice des variables

| Variable | Utilisation |
|---|---|
| `POSTGRES_USER` | Utilisateur PostgreSQL |
| `POSTGRES_PASSWORD` | Mot de passe PostgreSQL |
| `POSTGRES_DB` | Nom de la base |
| `POSTGRES_HOST` | Hôte interne PostgreSQL |
| `POSTGRES_PORT` | Port interne PostgreSQL |
| `SPARK_MASTER_URL` | Adresse du Spark Master |
| `SPARK_WORKER_MEMORY` | Mémoire par Worker |
| `SPARK_WORKER_CORES` | Nombre de cores par Worker |
| `CORE_CONF_fs_defaultFS` | Adresse HDFS |
| `CLUSTER_NAME` | Nom du cluster Hadoop |

### 8.2. Paramètres non sensibles

| Variable | Valeur configurée |
|---|---|
| `POSTGRES_HOST` | `postgres` |
| `POSTGRES_PORT` | `5432` |
| `SPARK_MASTER_URL` | `spark://spark-master:7077` |
| `SPARK_WORKER_MEMORY` | `1G` |
| `SPARK_WORKER_CORES` | `1` |
| `CORE_CONF_fs_defaultFS` | `hdfs://namenode:9000` |
| `CLUSTER_NAME` | `supply-chain-cluster` |

### 8.3. Gestion des configurations sensibles

Les paramètres sensibles sont stockés dans le fichier `.env`, qui est exclu du versionnement.

Le fichier `.env.example` fournit un modèle de configuration sans mot de passe réel.

Les valeurs sensibles ne doivent jamais être publiées dans :

- Le repository Git.
- Les fichiers de documentation.
- Les journaux expérimentaux.
- Les captures d'écran.
- Les descriptions de Pull Request.

## 9. Capacité du cluster

### 9.1. Ressources configurées

| Ressource | Capacité |
|---|---:|
| NameNodes | 1 |
| DataNodes | 2 |
| Facteur de réplication HDFS | 2 |
| Spark Masters | 1 |
| Spark Workers | 2 |
| Cores par Worker | 1 |
| Mémoire par Worker | 1024 MiB |
| Cores Spark totaux | 2 |
| Mémoire Spark totale | 2048 MiB |
| Brokers Kafka | 1 |
| Instances PostgreSQL | 1 |

### 9.2. Ressources disponibles sur la machine hôte

| Ressource | Configuration |
|---|---|
| Processeur | Intel Core i5-8265U |
| RAM physique | Environ 8 Go |
| Mémoire disponible pour Docker | 7.646 GiB |
| Consommation moyenne des huit services | 1.94 GiB |
| Part moyenne de la mémoire Docker utilisée | 25.4 % |

![Consommation mémoire](figures/02_memory_usage.png)

*Figure 2 — Consommation mémoire moyenne des services Docker.*

### 9.3. Utilisation CPU

![Utilisation CPU](figures/03_cpu_usage.png)

*Figure 3 — Évolution de l'utilisation CPU pendant la campagne de monitoring.*

Les mesures ont été collectées sur trois échantillons pour chacun des huit services, soit 24 observations.

Cette configuration est adaptée à un environnement académique local disposant de ressources limitées.

Les mesures correspondent à une infrastructure principalement au repos et ne constituent pas un benchmark sous charge.

### 9.4. Limites architecturales

L'infrastructure actuelle ne constitue pas une architecture de production à haute disponibilité.

Les principaux points de défaillance potentiels sont :

- Le NameNode unique.
- Le Spark Master unique.
- Le broker Kafka unique.
- L'instance PostgreSQL unique.
- L'hébergement de tous les conteneurs sur une seule machine physique.

La présence de deux DataNodes et de deux Spark Workers améliore les possibilités de réplication et de distribution des traitements, mais ne garantit pas une haute disponibilité globale.

## 10. État final

### 10.1. Disponibilité des services

| Service | État final |
|---|---|
| NameNode | Healthy |
| DataNode 1 | Healthy |
| DataNode 2 | Healthy |
| Kafka | Healthy |
| Spark Master | Healthy |
| Spark Worker 1 | Healthy |
| Spark Worker 2 | Healthy |
| PostgreSQL | Healthy |

**Nombre de services opérationnels :** 8/8.

L'état final a été validé le 28 novembre 2026 après l'exécution des scénarios automatisés de résilience.

### 10.2. Synthèse de validation

| Indicateur | Résultat |
|---|---|
| Services opérationnels | 8/8 |
| Smoke Test V2 | 8/8 PASS |
| Résilience automatisée | 5/5 PASS |
| DataNodes actifs | 2/2 |
| Spark Workers actifs | 2/2 |
| Arrêts forcés lors du test final | 0 |
| Conteneurs OOMKilled | 0 |
| Intégrité HDFS | HEALTHY |
| Persistance Kafka | PASS |
| Persistance PostgreSQL | PASS |

![Synthèse de validation](figures/07_validation_summary.png)

*Figure 4 — Synthèse des contrôles fonctionnels et des scénarios de résilience.*

## 11. Commandes de vérification

Toutes les commandes doivent être exécutées depuis la racine du repository.

### 11.1. Vérification de la configuration Docker Compose

    docker compose --env-file .env -f infra\docker-compose.yml config --quiet

### 11.2. Vérification de l'état des services

    docker compose --env-file .env -f infra\docker-compose.yml ps -a

### 11.3. Vérification des ressources

    infra\scripts\status.bat

### 11.4. Vérification du cluster HDFS

    docker exec hdfs-namenode hdfs dfsadmin -report

### 11.5. Vérification du cluster Spark

    curl.exe http://localhost:8080/json/

### 11.6. Vérification du broker Kafka

    docker exec kafka kafka-broker-api-versions.sh --bootstrap-server kafka:9092

### 11.7. Validation fonctionnelle complète

    powershell -NoProfile -ExecutionPolicy Bypass -File infra\scripts\smoke_test.ps1

## 12. Preuves expérimentales

| Fichier | Description |
|---|---|
| [baseline_services.txt](results/baseline_services.txt) | État initial des services |
| [baseline_resources.txt](results/baseline_resources.txt) | Ressources initiales |
| [resource_summary.csv](results/resource_summary.csv) | Synthèse des métriques |
| [resource_metrics.csv](results/monitoring/20261128_124630/resource_metrics.csv) | Mesures CPU et mémoire |
| [spark_status.json](results/monitoring/20261128_124630/spark_status.json) | État du cluster Spark |
| [hdfs_integrity_check.txt](results/hdfs_integrity_check.txt) | Contrôle d'intégrité HDFS |
| [smoke_test_v2_results.csv](results/smoke_test_v2_results.csv) | Résultats des contrôles fonctionnels |
| [resilience_results.csv](results/resilience/20261128_141446/resilience_results.csv) | Résultats des scénarios de résilience |
| [final_smoke_test.txt](results/final_smoke_test.txt) | Validation fonctionnelle finale |

## 13. Documentation associée

- [Présentation du livrable Week 6](README.md)
- [Audit de l'infrastructure](infrastructure_audit.md)
- [Guide de déploiement](deployment_guide.md)
- [Rapport de résilience](resilience_report.md)
- [Guide de récupération](recovery_guide.md)
- [Rapport final](final_report.md)

## 14. Conclusion

Cette matrice centralise les informations techniques nécessaires à l'administration, à la supervision et à la maintenance de l'infrastructure.

Elle fournit une vision structurée des services, des images Docker, des ports, des interfaces de communication, des dépendances, des volumes persistants et des ressources disponibles.

Les huit services ont été validés avec succès à l'issue de la campagne de résilience de la semaine 6.

L'infrastructure constitue une base opérationnelle et documentée pour l'intégration collective de la version candidate v0.9.

La validation indépendante depuis un nouveau clone, les tests sous charge et la reprise des traitements Streaming avec checkpoints restent à réaliser.

---

**Ijlal SELLAK**  
Membre 1 — Infrastructure & Orchestration  
Global Supply Chain Disruption Predictor — 2026
