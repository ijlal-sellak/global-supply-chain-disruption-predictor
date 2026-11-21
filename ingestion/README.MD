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
