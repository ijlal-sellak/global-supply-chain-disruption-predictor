# Big Data Infrastructure – Global Supply Chain Disruption Predictor

## 1. Overview

This directory contains the Docker-based infrastructure for the **Global Supply Chain Disruption Predictor** project.

The infrastructure provides the distributed services required to support the ingestion, storage and processing of supply chain data.

It is built around three main technologies:

- **Apache Kafka**: Real-time data ingestion and message streaming.
- **Apache Hadoop HDFS**: Distributed and fault-tolerant data storage.
- **Apache Spark**: Distributed data processing and analytics.

All services are orchestrated using Docker Compose and connected through a dedicated Docker bridge network.

## 2. Architecture

The infrastructure consists of seven containers:

| Component | Container | Role |
|---|---|---|
| HDFS NameNode | `hdfs-namenode` | Manages HDFS metadata and namespace |
| HDFS DataNode 1 | `hdfs-datanode-1` | Stores distributed data blocks |
| HDFS DataNode 2 | `hdfs-datanode-2` | Stores replicated data blocks |
| Kafka Broker | `kafka` | Handles real-time event streaming |
| Spark Master | `spark-master` | Coordinates distributed processing |
| Spark Worker 1 | `spark-worker-1` | Executes Spark tasks |
| Spark Worker 2 | `spark-worker-2` | Executes Spark tasks |

### Target Data Flow

The infrastructure is designed to support the following data flow:

```text
Historical Data / External APIs
              |
              v
       Data Ingestion
              |
              v
          Apache Kafka
              |
              v
    Spark Structured Streaming
              |
              v
       Data Processing
              |
              v
          HDFS Storage
          (Parquet)
              |
              v
       Spark SQL / Analytics
              |
              v
   Supply Chain Disruption
          Prediction
```

**Note:** This represents the target project architecture. The infrastructure services have been deployed and individually validated. The complete end-to-end streaming pipeline remains to be integrated.

## 3. Technologies

| Technology | Version / Image |
|---|---|
| Docker | Docker Engine 29.8.2 |
| Docker Compose | Compose V2 |
| Hadoop | 3.2.1 |
| Kafka | 3.6 |
| Spark | 3.5 |
| Java | Java 8 (Hadoop image) |

### Docker Images

- `bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8`
- `bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8`
- `bitnamilegacy/kafka:3.6`
- `bitnamilegacy/spark:3.5`

## 4. Project Structure

```text
infra/
│
├── docker-compose.yml
├── README.md
│
├── hdfs/
│   └── hadoop.env
│
├── kafka/
│
└── spark/
```

## 5. Network Configuration

All seven infrastructure containers are connected to the same Docker bridge network.

| Property | Value |
|---|---|
| Docker network | `infra_bigdata-network` |
| Driver | bridge |
| Subnet | `172.20.0.0/16` |
| Gateway | `172.20.0.1` |

Containers communicate through Docker service names rather than fixed IP addresses.

### Internal Service Addresses

| Service | Internal Address |
|---|---|
| Kafka | `kafka:9092` |
| HDFS NameNode | `namenode:9000` |
| Spark Master | `spark://spark-master:7077` |

## 6. HDFS Configuration

HDFS is configured with one NameNode and two DataNodes.

### HDFS Environment Variables

Configuration file: `hdfs/hadoop.env`

```env
CORE_CONF_fs_defaultFS=hdfs://namenode:9000
HDFS_CONF_dfs_replication=2
```

### HDFS Ports

| Port | Description |
|---|---|
| 9000 | NameNode RPC |
| 9870 | NameNode Web UI |

### Access HDFS Web Interface

http://localhost:9870

### Verify HDFS Status

```cmd
docker exec hdfs-namenode hdfs dfsadmin -report
```

The expected result is two live DataNodes.

### Test HDFS Storage

Create a test directory:

```cmd
docker exec hdfs-namenode hdfs dfs -mkdir -p /test
```

Create a local test file:

```cmd
docker exec hdfs-namenode bash -c "echo 'Test de replication HDFS' > /tmp/hdfs-test.txt"
```

Upload the file to HDFS:

```cmd
docker exec hdfs-namenode hdfs dfs -put -f /tmp/hdfs-test.txt /test/
```

Verify the file:

```cmd
docker exec hdfs-namenode hdfs dfs -ls /test
```

Verify replication and block locations:

```cmd
docker exec hdfs-namenode hdfs fsck /test/hdfs-test.txt -files -blocks -locations
```

Expected result:

- Replication factor: 2
- Two DataNodes storing the block
- File status: HEALTHY

## 7. Apache Spark Configuration

The Spark cluster consists of:

- One Spark Master.
- Two Spark Workers.

Each Worker is configured with:

- 1 CPU core.
- 1 GB memory.

### Spark Ports

| Port | Description |
|---|---|
| 7077 | Spark Master communication |
| 8080 | Spark Master Web UI |

### Access Spark Web UI

http://localhost:8080

### Verify Spark Cluster

```cmd
docker compose -f infra/docker-compose.yml ps
```

The Spark Master Web UI should show:

- Master status: ALIVE
- Worker 1: ALIVE
- Worker 2: ALIVE

To inspect the Spark Master process:

```cmd
docker exec spark-master bash -c "ps aux | grep '[o]rg.apache.spark.deploy.master.Master'"
```

## 8. Apache Kafka Configuration

Kafka runs in **KRaft mode**, without requiring an external ZooKeeper service.

The configuration uses one broker with both broker and controller roles.

### Kafka Listeners

| Listener | Address | Purpose |
|---|---|---|
| Internal | `kafka:9092` | Communication between Docker containers |
| External | `localhost:9094` | Access from the host machine |
| Controller | `kafka:9093` | KRaft controller communication |

### Kafka Port

| Port | Description |
|---|---|
| 9094 | External Kafka access |

### Verify Kafka Broker

```cmd
docker exec kafka kafka-broker-api-versions.sh --bootstrap-server localhost:9092
```

### Create a Test Topic

```cmd
docker exec kafka kafka-topics.sh --create --topic supply-chain-test --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### List Topics

```cmd
docker exec kafka kafka-topics.sh --list --bootstrap-server localhost:9092
```

### Describe a Topic

```cmd
docker exec kafka kafka-topics.sh --describe --topic supply-chain-test --bootstrap-server localhost:9092
```

### Test Producer

```cmd
docker exec -it kafka kafka-console-producer.sh --bootstrap-server localhost:9092 --topic supply-chain-test
```

Enter a test message:

```text
Test Kafka - Global Supply Chain Disruption Predictor
```

Press `Ctrl + C` to exit.

### Test Consumer

```cmd
docker exec kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic supply-chain-test --from-beginning --max-messages 1
```

The previously sent message should appear in the consumer output.

**Important:** Kafka currently runs with one broker. Therefore, the test topic uses replication factor 1. This is independent of HDFS, which uses replication factor 2.

## 9. Starting the Infrastructure

Run the following commands from the project root directory.

### Start All Services

```cmd
docker compose -f infra/docker-compose.yml up -d
```

### Check Container Status

```cmd
docker compose -f infra/docker-compose.yml ps
```

### View Logs

Kafka:

```cmd
docker compose -f infra/docker-compose.yml logs kafka
```

HDFS:

```cmd
docker compose -f infra/docker-compose.yml logs namenode datanode1 datanode2
```

Spark:

```cmd
docker compose -f infra/docker-compose.yml logs spark-master spark-worker-1 spark-worker-2
```

### Stop Services

```cmd
docker compose -f infra/docker-compose.yml stop
```

To restart services:

```cmd
docker compose -f infra/docker-compose.yml start
```

**Warning:** Avoid `docker compose down -v` because it deletes the persistent volumes and their stored data.

## 10. Persistent Storage

Docker volumes are used to persist service data.

| Volume | Purpose |
|---|---|
| `infra_namenode_data` | HDFS NameNode metadata |
| `infra_datanode1_data` | HDFS DataNode 1 storage |
| `infra_datanode2_data` | HDFS DataNode 2 storage |
| `infra_kafka_data` | Kafka broker data |

List Docker volumes:

```cmd
docker volume ls
```

These volumes should not be removed during normal development.

## 11. Team Connectivity Guide

This section explains how team members can connect their applications to the infrastructure.

### 11.1 Available Service Endpoints

| Service | Host Access (Windows) | Docker Network Access |
|---|---|---|
| Kafka | `localhost:9094` | `kafka:9092` |
| HDFS NameNode RPC | `localhost:9000` | `namenode:9000` |
| HDFS Web UI | `http://localhost:9870` | `http://namenode:9870` |
| Spark Master | `spark://localhost:7077` | `spark://spark-master:7077` |
| Spark Web UI | `http://localhost:8080` | `http://spark-master:8080` |

### 11.2 Connecting to Kafka

For an application running directly on the Windows host:

```python
bootstrap_servers = "localhost:9094"
```

For an application running inside the same Docker network:

```python
bootstrap_servers = "kafka:9092"
```

### 11.3 Connecting to HDFS

For applications running inside the Docker network:

```python
hdfs_uri = "hdfs://namenode:9000"
```

HDFS Web UI:

http://localhost:9870

### 11.4 Connecting to Spark

For applications running inside Docker:

```python
spark_master = "spark://spark-master:7077"
```

For applications running directly on the Windows host:

```python
spark_master = "spark://localhost:7077"
```

Spark Web UI:

http://localhost:8080

### 11.5 Docker Network Inspection

To inspect the shared Docker network:

```cmd
docker network inspect infra_bigdata-network
```

All infrastructure services should appear in the network inspection output.

### 11.6 Connectivity Tests

Test Kafka connectivity from the Spark Master container:

```cmd
docker exec spark-master bash -c "echo > /dev/tcp/kafka/9092"
```

Test HDFS connectivity:

```cmd
docker exec spark-master bash -c "echo > /dev/tcp/namenode/9000"
```

Test Spark Master connectivity from a Worker:

```cmd
docker exec spark-worker-1 bash -c "echo > /dev/tcp/spark-master/7077"
```

A successful command returns to the terminal without a connection error.

### 11.7 Remote Team Members

The Docker network `infra_bigdata-network` is local to the machine running Docker. It is not automatically accessible from other team members' computers.

If the infrastructure is hosted on one shared machine, remote applications must use that machine's reachable IP address or hostname, with the appropriate firewall and network configuration.

The `localhost` address always refers to the computer running the application, not another team member's computer.

## 12. Infrastructure Validation Status

The following components have been deployed and individually tested:

| Component | Validation | Status |
|---|---|---|
| HDFS NameNode | Service health and Web UI | Tested |
| HDFS DataNodes | Two live DataNodes | Tested |
| HDFS replication | Replication factor 2, healthy block | Tested |
| Kafka | Broker API and topic creation | Tested |
| Kafka messaging | Producer/consumer message exchange | Tested |
| Spark Master | Master process and Web UI | Tested |
| Spark Workers | Two workers ALIVE | Tested |
| Docker network | All seven containers connected | Tested |
| Internal connectivity | Kafka, HDFS and Spark TCP checks | Tested |
| Host connectivity | Ports 9094, 9870 and 8080 | Tested |

### Current Infrastructure Status

The infrastructure is deployed and operational.

The individual components and their network connectivity have been verified.

The complete Kafka → Spark Structured Streaming → HDFS pipeline remains to be integrated and tested by the relevant project team members.

---

**Project:** Global Supply Chain Disruption Predictor  
**Module:** M1 – Big Data Infrastructure  
**Orchestration:** Docker Compose

