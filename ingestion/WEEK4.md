# Semaine 4 — exécution indépendante de l'ingestion

Commandes depuis la racine du dépôt, compatibles CMD. Python 3.11 est le runtime testé. Les scripts historiques exécutés par chemin restent utilisables ; l'invocation `python -m ingestion...` est recommandée.

## Installation

```bat
python -m pip install -r ingestion/requirements-dev.txt
```

CSV préparé local attendu : `ingestion/data/processed/events.csv`. Il reste exclu de Git. Si le CSV brut est disponible, le script historique est réutilisable :

```bat
python -m ingestion.prepare_data --input ingestion/data/raw/DataCoSupplyChainDataset.csv --output ingestion/data/processed/events_week4.csv
```

Ne pas écraser le CSV historique pour la démonstration. Une fixture synthétique versionnée permet les tests sans dataset : `ingestion/fixtures/synthetic_events.csv` (quatre lignes, dont une date invalide et une ligne nullable).

## Sans Kafka

```bat
python -m ingestion.producer --input ingestion/fixtures/synthetic_events.csv --dry-run --rate 0 --max-events 4 --stats tmp/member2/dry-run.json
python -m ingestion.producer --input ingestion/data/processed/events.csv --dry-run --rate 0 --max-events 100
```

## Broker isolé et démonstration réelle

Docker Desktop doit être démarré. Le projet Compose `aya-week4-kafka` utilise uniquement le port IPv4 local 19092, son réseau privé et aucun volume partagé. Il réutilise l'image installée `apache/kafka:4.4.0`. Les données de test restent dans le conteneur ; `down` les supprime avec ce conteneur. Le fichier Compose de l'équipe n'est pas modifié.

```bat
docker compose -f ingestion/docker-compose.kafka-test.yml up -d --wait
docker compose -f ingestion/docker-compose.kafka-test.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic supply_chain_events --partitions 1 --replication-factor 1
python -m ingestion.producer --input ingestion/data/processed/events.csv --bootstrap-servers 127.0.0.1:19092 --topic supply_chain_events --rate 10 --max-events 100 --stats tmp/member2/publication.json
python -m ingestion.consumer_check --bootstrap-servers 127.0.0.1:19092 --topic supply_chain_events --count 100 --output tmp/member2/consumption.json
```

Le consumer part du premier offset disponible ; sur un topic déjà rempli, il peut lire des messages précédents. La suite d'intégration ci-dessous crée des noms de topics uniques pour prouver les offsets exacts d'une nouvelle exécution.

Variables optionnelles : `INGESTION_INPUT`, `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `INGESTION_RATE`. Les arguments CLI priment. Anciens alias conservés : `--broker`, `--limit`. Voir `python -m ingestion.producer --help` pour les délais/retries, fichier de rejets, statistiques et arrêt contrôlé.

## Tests

Tests unitaires sans broker (la désactivation de plugins évite le plugin Web3 global incompatible de cette machine) :

```bat
set PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
python -m pytest tests/test_ingestion_week4.py -q
set PYTEST_DISABLE_PLUGIN_AUTOLOAD=
```

Audit complet et fixtures synthétiques reproductibles :

```bat
python -m ingestion.audit_dataset
```

Tests d'intégration réels, séparés de pytest :

```bat
python -m ingestion.integration_check
```

Cette commande publie 100 événements aux consignes 10, 50 et 100/s, vérifie valeurs/clés/offsets, teste un endpoint indisponible, arrête puis redémarre **uniquement** le broker du Compose dédié, et teste un arrêt contrôlé suivi d'un rejeu. Ne pas lancer cette suite simultanément avec une autre démonstration utilisant ce même broker isolé. Les résultats sont dans `docs/evidence/week4_member2/` ; `--output tmp/member2/new-run` conserve les preuves versionnées.

Parsing Spark avec les installations locales déjà utilisées en semaine 3 :

```bat
powershell -NoProfile -ExecutionPolicy Bypass -File ml/run_windows.ps1 -Module ingestion.spark_contract_check
```

Ce test utilise le schéma et les transformations de l'équipe, sans démarrer HDFS, PostgreSQL ni son pipeline streaming. Il requiert le Spark et Java configurés dans `ml/run_windows.ps1`.

## Arrêt et reprise

`Ctrl+C` arrête les nouveaux envois et attend les confirmations en cours jusqu'au délai configuré. Sous Windows, un fichier d'arrêt permet aussi une démonstration déterministe :

```bat
python -m ingestion.producer --broker 127.0.0.1:19092 --rate 10 --max-events 1000 --stop-file tmp/member2/demo.stop
```

Dans un second terminal, créer le fichier : `echo stop>tmp\member2\demo.stop`. Pour une autre démonstration, choisir un nouveau nom de fichier absent. Une relance du producteur repart du début du CSV et peut republier les mêmes identifiants : pas de promesse exactly-once entre exécutions.

Pour arrêter seulement l'infrastructure de test en conservant son conteneur :

```bat
docker compose -f ingestion/docker-compose.kafka-test.yml stop
```

Rapport : [week4_member2_aya_sdour.md](../docs/week4_member2_aya_sdour.md). Contrat : [data_contract_member2.md](../docs/data_contract_member2.md).
