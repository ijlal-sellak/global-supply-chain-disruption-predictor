

\# Week 6 — Infrastructure Service Matrix



\## 1. Architecture générale



L'infrastructure repose sur huit services Docker

interconnectés à travers le réseau bigdata-network.



\## 2. Matrice des services



| Service | Image | Fonction |

|---|---|---|

| namenode | bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8 | Gestion des métadonnées HDFS |

| datanode1 | bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8 | Stockage distribué |

| datanode2 | bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8 | Stockage et réplication |

| kafka | bitnamilegacy/kafka:3.6 | Ingestion événementielle |

| spark-master | supply-chain-spark:3.5 | Orchestration des traitements |

| spark-worker-1 | bitnamilegacy/spark:3.5 | Exécution distribuée |

| spark-worker-2 | bitnamilegacy/spark:3.5 | Exécution distribuée |

| postgres | postgres:16 | Persistance relationnelle |



\## 3. Ports et accès



| Service | Port interne | Port hôte |

|---|---|---|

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



PostgreSQL est accessible depuis la machine hôte

sur 127.0.0.1:5433.



\## 4. Interfaces de communication



| Source | Destination | Adresse interne |

|---|---|---|

| Spark | Kafka | kafka:9092 |

| Spark | PostgreSQL | postgres:5432 |

| Spark | HDFS | hdfs://namenode:9000 |

| Spark Workers | Spark Master | spark://spark-master:7077 |

| HDFS DataNodes | NameNode | namenode:9000 |



\## 5. Volumes persistants



| Volume | Service | Point de montage |

|---|---|---|

| namenode\_data | NameNode | /hadoop/dfs/name |

| datanode1\_data | DataNode 1 | /hadoop/dfs/data |

| datanode2\_data | DataNode 2 | /hadoop/dfs/data |

| kafka\_data | Kafka | /bitnami/kafka |

| postgres\_data | PostgreSQL | /var/lib/postgresql/data |



Les volumes permettent de conserver les données

lors de l'arrêt et du redémarrage des conteneurs.



\## 6. Dépendances



| Service | Dépendance | Condition |

|---|---|---|

| DataNode 1 | NameNode | Service démarré et précondition HTTP |

| DataNode 2 | NameNode | Service démarré et précondition HTTP |

| Spark Worker 1 | Spark Master | service\_healthy |

| Spark Worker 2 | Spark Master | service\_healthy |

| Kafka | Aucune dépendance Compose | Mode KRaft |

| PostgreSQL | Aucune dépendance Compose | Initialisation autonome |



Les dépendances applicatives entre Spark,

Kafka, HDFS et PostgreSQL sont vérifiées

par les tests de connectivité.



\## 7. Healthchecks et validation fonctionnelle



| Service | Vérification |

|---|---|

| NameNode | Healthcheck de l'image et vérification HDFS |

| DataNode 1 | Healthcheck de l'image et enregistrement HDFS |

| DataNode 2 | Healthcheck de l'image et enregistrement HDFS |

| Kafka | kafka-broker-api-versions.sh |

| Spark Master | Connexion TCP sur spark-master:7077 |

| Spark Worker 1 | Présence du processus JVM Worker |

| Spark Worker 2 | Présence du processus JVM Worker |

| PostgreSQL | pg\_isready |



Le Smoke Test complète ces contrôles avec

des vérifications fonctionnelles de lecture,

d'écriture et de communication.



\## 8. Variables d'environnement



| Variable | Utilisation |

|---|---|

| POSTGRES\_USER | Utilisateur PostgreSQL |

| POSTGRES\_PASSWORD | Mot de passe PostgreSQL |

| POSTGRES\_DB | Nom de la base |

| POSTGRES\_HOST | Hôte interne PostgreSQL |

| POSTGRES\_PORT | Port interne PostgreSQL |

| SPARK\_MASTER\_URL | Adresse du Spark Master |

| SPARK\_WORKER\_MEMORY | Mémoire par Worker |

| SPARK\_WORKER\_CORES | Nombre de cores par Worker |

| CORE\_CONF\_fs\_defaultFS | Adresse HDFS |

| CLUSTER\_NAME | Nom du cluster Hadoop |



Les paramètres sensibles sont stockés dans .env,

qui est exclu du versionnement.



\## 9. Capacité du cluster



| Ressource | Capacité |

|---|---|

| DataNodes | 2 |

| Facteur de réplication HDFS | 2 |

| Spark Workers | 2 |

| Cores par Worker | 1 |

| Mémoire par Worker | 1024 MiB |

| Cores Spark totaux | 2 |

| Mémoire Spark totale | 2048 MiB |

| Brokers Kafka | 1 |



Cette configuration est adaptée à un environnement

académique local disposant de ressources limitées.



Elle ne constitue pas une architecture de production

à haute disponibilité.



\## 10. État final



| Service | État |

|---|---|

| NameNode | Healthy |

| DataNode 1 | Healthy |

| DataNode 2 | Healthy |

| Kafka | Healthy |

| Spark Master | Healthy |

| Spark Worker 1 | Healthy |

| Spark Worker 2 | Healthy |

| PostgreSQL | Healthy |



État validé le 28 novembre 2026 après l'exécution

des scénarios automatisés de résilience.



