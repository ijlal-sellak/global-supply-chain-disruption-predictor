# DataCo Ingestion — MEM2 -AYA SDOUR

## Overview

This module prepares historical DataCo supply-chain records and replays them into Apache Kafka as JSON events.

**Pipeline:** DataCo CSV → Python preprocessing → Prepared events → Kafka producer → Spark Structured Streaming.

## Dataset

Source: [DataCo SMART Supply Chain](https://data.mendeley.com/datasets/8gx2fvg2k6/5)

Original filename: `DataCoSupplyChainDataset.csv`

Local input path: `ingestion/data/raw/DataCoSupplyChainDataset.csv`

Prepared output: `ingestion/data/processed/events.csv`

The prepared dataset is deduplicated at order level and contains 65,752 unique orders in the validated run.

## Requirements

- Python 3.12
- Docker Desktop
- Apache Kafka
- Python dependencies from `ingestion/requirements.txt`

## Installation

From the project root:

```powershell
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r ingestion/requirements.txt
```

## Prepare historical data

```powershell
python ingestion/prepare_data.py --input ingestion/data/raw/DataCoSupplyChainDataset.csv --output ingestion/data/processed/events.csv
```

Expected validated results:

- 65,752 unique orders
- Late-delivery-risk fraction: 0.5482

## Start Kafka

Use the shared Kafka infrastructure provided by Member 1.

For independent local testing, a Kafka container named `kafka-member2` was used with `localhost:9092`.

## Publish events

```powershell
python ingestion/producer.py --input ingestion/data/processed/events.csv --broker localhost:9092 --topic supply_chain_events --limit 100 --rate 10
```

## Verify messages

```powershell
python ingestion/consumer_check.py --broker localhost:9092 --topic supply_chain_events --count 100
```

## Data contract

See `docs/data_contract_member2.md`.

The Kafka events contain order identifiers, timestamps, shipping information, delay measurements and late-delivery indicators.

## Integration with Member 3

Spark Structured Streaming should subscribe to `supply_chain_events` and decode the JSON events using the shared data contract.

The Kafka broker hostname must match the deployment environment. `localhost:9092` is appropriate only when the client can access the broker through that address.

## Evidence

Validated test outputs are stored in `docs/evidence/member2/`.

A separate test topic, `supply_chain_real_test`, was used to verify 100 real DataCo events, with Kafka end offset 100 and 100 messages successfully consumed.
# Semaine 6 — benchmarks, DLQ et résilience (Membre 2)

Les fonctionnalités et commandes historiques ci-dessous sont conservées.
Le rapport semaine 6 se trouve dans `docs/week6/member2/07_final_report.md`.

Prérequis : Python 3.12, Docker Desktop en mode Linux, environ 2 Go libres
pour les essais, port local 29092 libre. Les essais de panne n'utilisent que
le compose dédié, jamais les services de l'équipe.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r ingestion/requirements-week6.txt
docker --context desktop-linux compose -f ingestion/docker-compose.week6.yml up -d
python -m ingestion.benchmark --input ingestion/fixtures/week5/valid_100.jsonl --records 100 --run-id demonstration-001 --output tmp/demo-001.json
```

Le benchmark crée son topic `supply_chain_week6_benchmark` si absent,
sans supprimer de messages ou topics existants. Choisir un fichier de
sortie neuf et un run-id distinct pour chaque démonstration. Les watermarks
avant le run isolent ses messages des essais précédents.

```powershell
# Un CSV DataCo préparé par prepare_data.py, non versionné, est nécessaire.
$env:INGESTION_INPUT='C:\chemin\vers\events.csv'
python -m ingestion.benchmark_suite --input $env:INGESTION_INPUT --output tmp/benchmark-demo --repeats 2
# Producteur historique + profil explicite et traçabilité technique
python -m ingestion.producer --input ingestion/fixtures/week5/valid_100.jsonl --bootstrap-servers 127.0.0.1:29092 --topic supply_chain_week6_benchmark --max-events 100 --rate 0 --profile baseline --run-id demo-producer --stats tmp/producer-stats.json
python -m ingestion.consumer_check --bootstrap-servers 127.0.0.1:29092 --topic supply_chain_week6_benchmark --count 100 --output tmp/consumer-check.json
# Pour isoler exactement un nouveau lot, préférer benchmark (watermarks avant/après).
python -m ingestion.dlq --journal tmp/member2/week6-dlq.jsonl --bootstrap-servers 127.0.0.1:29092
python -m ingestion.monitor_lag --topic supply_chain_week6_benchmark --group nom-du-consommateur
python -m ingestion.contract_week6 --output tmp/contract.json
```

Créer la DLQ explicitement avant un producteur avec `--dlq-topic` :

```powershell
docker --context desktop-linux exec member2-week6-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic supply_chain_week6_dlq --partitions 1 --replication-factor 1
python -m ingestion.producer --input ingestion/fixtures/week5/invalid.jsonl --bootstrap-servers 127.0.0.1:29092 --topic supply_chain_week6_benchmark --rate 0 --run-id demo-dlq --dlq-topic supply_chain_week6_dlq
docker --context desktop-linux exec member2-week6-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic supply_chain_week6_dlq --from-beginning --max-messages 1 --timeout-ms 10000
```

Tests séparés et opt-in :

```powershell
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD='1'
python -m pytest -v
$env:WEEK6_KAFKA='1'
python -m pytest tests/test_week6_integration.py -v -s
# Ne pas lancer la résilience pendant les benchmarks.
python -m ingestion.resilience --execute-isolated-faults
# Charge automatique distincte (nécessite INGESTION_INPUT) :
$env:WEEK6_LOAD='1'
python -m pytest tests/test_week6_load.py -v
```

Les tests unitaires par défaut ne démarrent ni Kafka ni les pannes. Le
test de résilience pytest demande séparément `WEEK6_FAULTS=1`. Le script
de panne vérifie nom et label Compose avant chaque arrêt/redémarrage.

Résultats : `docs/week6/member2/results/`, figures : `figures/`, captures
réelles : `screenshots/`. Pour photographier les étapes dans un vrai
terminal visible, utiliser `ingestion/week6_live_demo.ps1 -Step audit`,
`-Step benchmarks -DataInput ...`, `-Step integration`, `-Step resilience`,
`-Step results` ou `-Step tests`. Adapter `-Python` au chemin de l'environnement.

Dépannage : démarrer Docker Desktop si son pipe est absent; vérifier le
port 29092 et le statut du seul conteneur `member2-week6-kafka`; conserver
le journal DLQ et son sidecar d'ACK ensemble; choisir un nouvel output si
un benchmark refuse d'écraser une preuve. Un groupe sans offsets validés
affiche `lag: null`, pas un faux zéro. Le benchmark mesure séparément le
retard de la position de lecture de son consommateur affecté manuellement.

---
