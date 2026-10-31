\# Infrastructure — Global Supply Chain Disruption Predictor



\## 1. Overview



This directory contains the Docker-based infrastructure for the Global Supply Chain Disruption Predictor project.



It provides the distributed services required for data ingestion, stream processing, and distributed storage.



\## 2. Architecture



The infrastructure is orchestrated using Docker Compose and consists of seven containers.



| Component | Service | Role |

|---|---|---|

| HDFS | NameNode | Manages HDFS metadata |

| HDFS | DataNode 1 | Stores distributed data blocks |

| HDFS | DataNode 2 | Stores replicated data blocks |

| Apache Spark | Spark Master | Coordinates distributed processing |

| Apache Spark | Spark Worker 1 | Executes processing tasks |

| Apache Spark | Spark Worker 2 | Executes processing tasks |

| Apache Kafka | Kafka Broker | Handles real-time data streaming |



\### Target Data Flow



Historical Data / APIs → Python Producer → Kafka → Spark Structured Streaming → HDFS (Parquet) → Spark SQL



\## 3. Technologies



\- Docker and Docker Compose

\- Apache Kafka 3.6

\- Apache Spark 3.5

\- Hadoop HDFS 3.2.1



\## 4. Prerequisites



\- Docker Desktop installed and running

\- Docker Compose available

\- Git

\- Sufficient RAM and disk space for the containers



\## 5. Project Structure



```text

infra/

├── docker-compose.yml

├── README.md

├── hdfs/

│   └── hadoop.env

├── kafka/

└── spark/

```



\## 6. Configuration



\### HDFS



The HDFS configuration is defined in `hdfs/hadoop.env`.



\- Default filesystem: `hdfs://namenode:9000`

\- HDFS replication factor: `2`

\- One NameNode and two DataNodes.



\### Spark



\- Spark Master: `spark://spark-master:7077`

\- Two Spark Workers are configured.

\- Each worker is configured with 1 CPU core and 1 GB of memory.



\### Kafka



\- Kafka broker runs in KRaft mode.

\- Internal listener: `kafka:9092`

\- External listener: `localhost:9094`

\- A single broker is configured.



\## 7. Starting the Infrastructure



Run the following command from the project root:



```bash

docker compose -f infra/docker-compose.yml up -d

```



Check container status:



```bash

docker compose -f infra/docker-compose.yml ps

```



Validate the Compose configuration:



```bash

docker compose -f infra/docker-compose.yml config --quiet

```



\## 8. Accessing Services



| Service | URL / Address |

|---|---|

| HDFS NameNode UI | http://localhost:9870 |

| Spark Master UI | http://localhost:8080 |

| Spark Master | spark://localhost:7077 |

| Kafka external listener | localhost:9094 |



\## 9. Infrastructure Validation



\### HDFS



Check registered DataNodes:



```bash

docker exec hdfs-namenode hdfs dfsadmin -report

```



Check file replication:



```bash

docker exec hdfs-namenode hdfs fsck /test/hdfs-test.txt -files -blocks -locations

```



Expected replication factor: `2`.



\### Spark



Check Spark Master status and registered workers:



```bash

curl http://localhost:8080/json/

```



Expected result: Spark Master alive with two registered workers.



\### Kafka



List topics:



```bash

docker exec kafka kafka-topics.sh --list --bootstrap-server localhost:9092

```



Describe the test topic:



```bash

docker exec kafka kafka-topics.sh --describe --topic supply-chain-test --bootstrap-server localhost:9092

```



Test message production:



```bash

docker exec -it kafka kafka-console-producer.sh --topic supply-chain-test --bootstrap-server localhost:9092

```



In another terminal, start the consumer:



```bash

docker exec -it kafka kafka-console-consumer.sh --topic supply-chain-test --bootstrap-server localhost:9092 --from-beginning

```



Type a message in the producer terminal and verify that it appears in the consumer terminal.



Note: `supply-chain-test` is a manually created test topic. The test broker uses a replication factor of 1 because the infrastructure currently has one Kafka broker.



\## 10. Persistent Storage



Docker named volumes are used to preserve data:



\- `infra\_namenode\_data`

\- `infra\_datanode1\_data`

\- `infra\_datanode2\_data`

\- `infra\_kafka\_data`



List Docker volumes:



```bash

docker volume ls

```



These volumes must not be deleted when restarting the infrastructure.



\## 11. Stopping the Infrastructure



Stop containers without deleting persistent volumes:



```bash

docker compose -f infra/docker-compose.yml down

```



To restart:



```bash

docker compose -f infra/docker-compose.yml up -d

```



\*\*Warning:\*\* Do not use `docker compose down -v`, as this removes the associated persistent volumes.



\## 12. Current Implementation Status



The following infrastructure components have been deployed and tested:



\- HDFS NameNode and two DataNodes.

\- HDFS file replication with replication factor 2.

\- Spark Master and two registered Workers.

\- Kafka broker in KRaft mode.

\- Kafka topic creation and Producer/Consumer communication.

\- Docker persistent volume configuration.



The complete integration of Kafka, Spark Structured Streaming, and HDFS into an end-to-end data pipeline remains part of the subsequent development work.

