
# Spark Structured Streaming

## Project
Global Supply Chain Disruption Predictor

## Objective
Read supply chain events from Kafka, clean and transform
the data using Spark Structured Streaming, then store
the results in HDFS in Parquet format.

## Architecture

Kafka -> Spark Structured Streaming -> HDFS (Parquet)

## Files

- schema.py: Defines the JSON event schema.
- transformations.py: Cleans and transforms incoming events.
- spark_streaming.py: Main Spark streaming application.
- validate_local.py: Performs local data validation using Pandas.

## Kafka Configuration

- Bootstrap server: kafka:9092
- Topic: supply_chain_events

## HDFS Configuration

- Output: hdfs://namenode:9000/supply-chain/events
- Checkpoint: hdfs://namenode:9000/checkpoints/supply-chain-streaming

## Data Processing

1. Read messages from Kafka.
2. Convert JSON messages into structured columns.
3. Convert date strings into timestamps.
4. Remove events with missing identifiers or invalid event dates.
5. Add an event_date column.
6. Write the results in Parquet format.

## Checkpointing

Spark checkpoints are stored in HDFS to preserve
streaming progress and support recovery.

## Local Validation

The validate_local.py script validates the prepared CSV
and generates a local Parquet file for testing.

## Integration Status

The complete Kafka-Spark-HDFS integration must be tested
with the Docker infrastructure running.
