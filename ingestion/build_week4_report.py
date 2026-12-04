"""Build the Week 4 report from observed evidence, refusing incomplete checks."""
import importlib.metadata
import json
from pathlib import Path
import platform
import subprocess
import xml.etree.ElementTree as ET


def main():
    root = Path('docs/evidence/week4_member2')
    def read(name):
        return json.loads((root / name).read_text(encoding='utf-8-sig'))
    integration = read('integration_results.json')
    performance = read('performance.json')
    dataset = read('dataset_audit.json')
    validation = read('full_contract_validation.json')
    spark = read('spark_contract.json')
    anomaly = read('anomalies.json')
    suite = ET.parse(root / 'unit_tests.xml').getroot().find('testsuite').attrib
    assert integration['status'] == spark['status'] == 'passed'
    assert (root / 'integration_exit_code.txt').read_text().strip() == '0'
    assert all(int(suite[k]) == 0 for k in ('failures', 'errors', 'skipped'))
    assert validation['invalid'] == 0
    for row in performance:
        assert row['topic'].startswith(integration['topic_prefix'])
        assert row['confirmed'] == 100 and row['delivery_errors'] == row['pending'] == 0
    environment = dict(python=platform.python_version(), platform=platform.platform(),
                       packages={p: importlib.metadata.version(p) for p in ('pandas', 'confluent-kafka', 'jsonschema', 'pytest')},
                       kafka_image='apache/kafka:4.4.0', spark=spark['spark'])
    (root / 'environment.json').write_text(json.dumps(environment, indent=2), encoding='utf-8')
    table = '\n'.join(f"| {r['requested_rate']:.0f} | {r['confirmed']} | {r['duration_seconds']:.3f} | {r['confirmed_per_second']:.3f} | {r['delivery_errors']} |" for r in performance)
    checks = integration['checks']
    report = f'''# Semaine 4 — Membre 2 : Aya SDOUR
## Global Supply Chain Disruption Predictor — ingestion Kafka et contrat de données

Date de la suite d'intégration (UTC) : {integration['timestamp_utc']}.
Branche : `feature/week4-member2-kafka-ingestion`, créée depuis `origin/main` au commit `55eeb4f`.

## 1. Mission et périmètre

La mission consiste à fiabiliser la préparation, la validation et le rejeu d'événements DataCo vers Kafka, indépendamment de l'orchestration, de PostgreSQL et de l'entraînement ML. Le producteur existant est réutilisé et amélioré. Les composants Spark, le Compose partagé, les modèles et les tests ML ne sont pas modifiés. Le README principal reçoit uniquement une section supplémentaire.

Le dépôt utilisé est celui de l'équipe ijlal-sellak/global-supply-chain-disruption-predictor. L'URL ay0788 présente dans un exemple de clonage de la consigne n'est pas utilisée : le dépôt correct existait déjà. Aucun reclonage, nettoyage destructif ou écrasement du travail local n'a été effectué. Les changements amont déjà présents sur main, y compris l'organisation des rapports de semaine 3, sont conservés.

## 2. Travaux précédents vérifiés

Les commits `2a04161`, `135c907`, `c6ecd6b` et `9008998` documentent respectivement le producteur initial, les preuves notebook/Kafka, le test sur données réelles et le partage des données préparées. Les branches ingestion et complete-ingestion-datasets ont été examinées. Les preuves historiques dans `docs/evidence/member2/` datent du 31 octobre 2026 : elles annoncent 65 752 commandes et 100 messages sur supply_chain_real_test, offset final 100. Ce sont des preuves historiques, distinctes des nouveaux topics semaine 4.

Le code antérieur lisait le CSV, convertissait les nombres, ajoutait ingestion_time et publiait avec acks=all et idempotence. Il n'avait ni contrat machine, ni compteurs de confirmations positives, ni rejets par ligne, ni limite de retry de file pleine. Le consumer vérifiait surtout un nombre de messages. Aucun test unitaire d'ingestion n'était présent ; les tests ML appartiennent à un autre périmètre.

## 3. Données réellement disponibles

Le CSV préparé local `ingestion/data/processed/events.csv` contient **{dataset['rows']} lignes et {dataset['distinct_orders']} commandes distinctes**, vérifiées pendant cette semaine. Classe 0 : {dataset['labels']['0']} ; classe 1 : {dataset['labels']['1']} ; cible vide : {dataset['labels']['']}.

SHA-256 du CSV : `{dataset['sha256']}`. Le fichier de données complet reste hors Git. Le CSV DataCo brut n'est pas présent localement ; aucune nouvelle préparation complète depuis le brut n'est revendiquée. `prepare_data.py` est conservé et son comportement de sélection de colonnes, déduplication et calcul de délais est testé sur une petite source synthétique.

Colonnes préparées : {', '.join('`' + c + '`' for c in dataset['columns'])}. Aucune colonne portuaire, origine inventée ou modalité mer/air/rail n'est ajoutée.

La validation finale sur l'intégralité du CSV a lu {validation['read']} événements, accepté {validation['valid']} et rejeté {validation['invalid']}. Cela prouve le respect du contrat disponible, pas la véracité métier des labels d'origine.

## 4. Architecture du producteur

```text
CSV préparé → liste blanche / conversions → JSON Schema + règles métier
                                               ├─ invalide → rejet local sans payload → ligne suivante
                                               └─ valide → cadence → Producer Kafka → callback → statistiques
Kafka → consumer de vérification → validation JSON, clé, identifiants et offsets
```

`producer.py` conserve les anciens alias `--broker` et `--limit`, et ajoute `--bootstrap-servers` et `--max-events`. Le topic, le fichier, le broker et le débit sont configurables par CLI ; des variables d'environnement sont également disponibles. Les appels par chemin et par module restent supportés. Le dry-run ne construit aucun client Kafka.

Le nombre maximal désigne les lignes examinées, y compris les rejets. La cadence 0 signifie sans temporisation ; une limite 0 ne traite rien. Les temporisations n'effectuent pas de rattrapage en rafale après une attente prolongée. Les logs applicatifs sont JSON, les diagnostics de la bibliothèque sont séparés sur stderr dans les preuves.

## 5. Contrat JSON et compatibilité

Le [contrat détaillé](data_contract_member2.md) et le [JSON Schema](../ingestion/schemas/order_event.schema.json) conservent les seize champs historiques. Les données métier restent au premier niveau. La seule nouvelle propriété est `_metadata`, qui contient schema_version=1.0 et la source technique ; le schéma Spark explicite l'ignore.

L'identifiant reste `dataco-order-<order_id>` et sert de clé Kafka. Il est stable lors d'un rejeu, contrairement à ingestion_time, produit en UTC à chaque émission. Les dates historiques gardent leur absence de fuseau si la source n'en fournit pas. Les champs métier optionnels vides deviennent null, sans créer de faux label 0. Le schéma accepte les événements historiques sans métadonnées ; une version explicitement inconnue est rejetée.

La validation couvre présence, types, dates calendaires, cohérence des identifiants, nombres finis et sérialisation JSON stricte. Le label doit être un entier JSON, pas un booléen ni un token décimal tel que 1.0, afin de rester compatible avec IntegerType dans Spark. Une liste blanche empêche de recopier des colonnes personnelles du CSV.

## 6. Livraison, retries et arrêt

Le client demande acks=all et enable.idempotence. Les callbacks traités par poll/flush distinguent succès et erreurs ; une mise en file locale n'est pas comptée comme une livraison. Les compteurs enqueued, confirmed, delivery_errors, enqueue_errors et pending restent séparés. Les retries réseau et le backoff de reconnexion sont gérés par librdkafka jusqu'au délai de livraison. Le compteur retries du script concerne les tentatives de mise en file après BufferError, avec backoff exponentiel borné.

Un arrêt Ctrl+C/SIGTERM ou via stop-file cesse les nouvelles publications et tente un flush borné. Le code 130 signale l'interruption contrôlée ; 1 signale une erreur technique ou de livraison ; 0 peut inclure des rejets, explicitement comptés. La suite Windows utilise le stop-file pour une interruption reproductible et ne prétend pas simuler tous les signaux de tous les OS.

L'idempotence du client n'est pas une garantie exactly-once après redémarrage. Le rejeu repart au début du CSV ; le consommateur final doit dédupliquer event_id selon sa politique. Aucun checkpoint de reprise transactionnelle n'est inventé.

## 7. Installation et commandes

Environnement exécuté : Python {environment['python']}, pandas {environment['packages']['pandas']}, confluent-kafka {environment['packages']['confluent-kafka']}, jsonschema {environment['packages']['jsonschema']}, pytest {environment['packages']['pytest']}, Kafka 4.4.0 et Spark {spark['spark']} pour le test de parsing.

Depuis la racine du dépôt, dans CMD :

```bat
python -m pip install -r ingestion/requirements-dev.txt
python -m ingestion.producer --input ingestion/fixtures/synthetic_events.csv --dry-run --rate 0 --max-events 4
docker compose -f ingestion/docker-compose.kafka-test.yml up -d --wait
docker compose -f ingestion/docker-compose.kafka-test.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic supply_chain_events --partitions 1 --replication-factor 1
python -m ingestion.producer --input ingestion/data/processed/events.csv --bootstrap-servers 127.0.0.1:19092 --topic supply_chain_events --rate 10 --max-events 100 --stats tmp/member2/publication.json
python -m ingestion.consumer_check --bootstrap-servers 127.0.0.1:19092 --topic supply_chain_events --count 100
```

Le [guide complet](../ingestion/WEEK4.md) documente préparation, paramètres, variables, arrêt et contraintes. Le Compose dédié utilise le projet aya-week4-kafka, un réseau séparé et le port 19092 lié à 127.0.0.1. Il ne partage ni volumes ni noms de conteneurs avec l'infrastructure d'équipe. Il s'agit d'un broker local unique de démonstration, pas d'une configuration de production.

## 8. Test A : sans Kafka et anomalies

Le dry-run sur 100 lignes réelles valide 100 événements, sans en mettre en file et sans confirmations Kafka. La fixture synthétique de quatre lignes donne {anomaly['validated']} événements valides et {anomaly['rejected']} rejet : une date du 30 février. La ligne suivant le rejet est traitée. Une autre ligne contient des champs nullables, acceptés et sérialisés comme null. Le fichier de rejet contient seulement numéro de ligne et motif.

Preuves : dry_run.json/.jsonl, anomalies.json, anomalies_rejects.jsonl et fixtures/valid_events.jsonl. Les fixtures sont explicitement synthétiques, jamais présentées comme une collecte réelle.

## 9. Test B : publication et consommation Kafka

La suite crée un topic unique par mesure sous le préfixe `{integration['topic_prefix']}`. Pour chacun des trois topics : 100 publications confirmées, 100 événements consommés, 100 identifiants distincts, clés conformes, JSON valides. La partition 0 présente les offsets consommés 0 à 99 et les watermarks low=0/high=100. L'offset high est l'offset suivant, pas le numéro du dernier message.

Les consommateurs n'écrivent pas de commits de groupe. Ils partent du premier offset disponible et vérifient l'ordre par partition. Les résultats détaillés sont dans rate_10_consumer.json, rate_50_consumer.json et rate_100_consumer.json.

## 10. Test C : robustesse

- Endpoint indisponible : {checks['unavailable']['enqueued']} événements mis en file, {checks['unavailable']['confirmed']} confirmation, {checks['unavailable']['delivery_errors']} erreurs de livraison ; échec détecté, code 1 attendu, durée {checks['unavailable']['duration_seconds']:.3f} s.
- Broker temporairement arrêté : le producteur démarre pendant l'arrêt, le broker dédié redémarre, puis {checks['recovery']['confirmed']} événements sont confirmés et consommés ; durée producteur {checks['recovery']['duration_seconds']:.3f} s, sans erreur finale ni message pending.
- Arrêt contrôlé : {checks['interrupted']['confirmed']} messages confirmés, pending={checks['interrupted']['pending']}, code 130 attendu. Les signaux d'arrêt cessent les nouveaux envois avant le flush.
- Relance : {checks['restarted']['confirmed']} confirmations supplémentaires. La consommation observe {checks['replay_duplicates']} identifiants répétés, preuve que relancer le CSV nécessite une déduplication downstream.

Les erreurs réseau dans les fichiers stderr des essais de panne sont attendues ; elles ne sont pas masquées ni confondues avec un échec de la suite globale. integration_results.json indique passed et integration_exit_code.txt vaut 0.

## 11. Test D : performances observées

| Consigne événements/s | Confirmés | Durée producteur (s) | Débit confirmé réel/s | Erreurs de livraison |
|---|---:|---:|---:|---:|
{table}

Le débit réel est confirmed / durée mesurée avec une horloge monotone, depuis l'entrée dans le producteur jusqu'à la fin du flush. Il inclut initialisation du client, lecture, validation, temporisation et confirmations ; il exclut le lancement/import du processus Python et la consommation de vérification. Un petit lot de 100 messages sur Windows/Docker, avec d'autres services locaux, ne mesure pas la capacité maximale de Kafka.

Les consignes ne sont pas toutes atteintes et les résultats peuvent être non monotones. Aucune répétition statistique, isolation de charge ou intervalle de confiance ne permet d'attribuer ces variations à une cause précise. La conclusion vérifiable est la livraison intégrale sans erreur finale à ces trois consignes, pas une garantie de SLA.

## 12. Tests automatisés

**{suite['tests']} tests unitaires réussis**, 0 échec, 0 erreur, 0 ignoré (unit_tests.xml). Ils couvrent préparation/déduplication, schéma, sérialisation, nulls, identifiants, paramètres CLI, dry-run, rejets, erreurs de connexion, file pleine, confirmations/failures/pending mockés et vérification des messages consommés. Les tests fonctionnent sans broker ; les tests Docker sont séparés dans integration_check.py.

```bat
set PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
python -m pytest tests/test_ingestion_week4.py -q
set PYTEST_DISABLE_PLUGIN_AUTOLOAD=
python -m ingestion.audit_dataset
python -m ingestion.integration_check --output tmp/member2/new-run
```

La variable pytest évite un plugin Web3 global incompatible de la machine et n'altère pas les tests. La suite d'intégration ne doit pas partager son broker avec une démonstration simultanée car elle l'arrête volontairement.

## 13. Compatibilité Spark réellement testée

Le test utilise `streaming/schema.py::EVENT_SCHEMA` et `streaming/transformations.py::clean_events` sans modification. Spark {spark['spark']} lit deux événements JSON synthétiques : parsing réussi, identifiants conservés, nombres et nulls préservés, timestamps convertis, métadonnées supplémentaires ignorées. Preuve : spark_contract.json.

```bat
powershell -NoProfile -ExecutionPolicy Bypass -File ml/run_windows.ps1 -Module ingestion.spark_contract_check
```

C'est un test de parsing batch avec le schéma du streaming, pas un déploiement Kafka→Spark→HDFS→PostgreSQL. Le Compose partagé référence Spark 3.5 ; le test ici utilise le Spark local 4.3.0 déjà disponible. Le connecteur Kafka et le runtime réels du pipeline final restent à aligner et vérifier par les membres concernés. Les limites du preprocessing ML de semaine 3 restent indépendantes de cette ingestion.

## 14. Difficultés et limites

Le lanceur Windows demande une élévation même pour les commandes de lecture (erreur 740). Docker Desktop était arrêté et le client confluent-kafka absent ; Docker a été démarré et le client installé. L'image Kafka 4.4.0 déjà présente est réutilisée. Le premier essai rencontrait une résolution localhost en IPv6 alors que le port Docker était IPv4 : l'adresse annoncée du seul broker de test devient 127.0.0.1. La redirection native stderr de PowerShell pouvait donner un statut de shell ambigu ; la dernière suite est capturée par subprocess Python avec son code réel enregistré.

Les warnings Hadoop natif/winutils du smoke test Spark persistent, mais le wrapper local de semaine 3 permet le parsing et le test passe. Aucun binaire système ni code Spark d'équipe n'est remplacé.

Le brut DataCo est absent. Le nettoyage historique imputait les labels manquants à 0 et réduisait les articles à une commande ; ces choix antérieurs ne sont pas réinterprétés comme un audit de la source brute. Les dates n'ont pas de fuseau métier établi. Le système rejoue des résultats historiques, pas des perturbations live. Il ne faut pas utiliser les résultats de livraison comme features disponibles à la création d'une commande.

Le broker est unique, local, sans TLS/SASL et avec réplication 1. Pas de test multi-broker, de charge longue durée, de checkpoint de reprise ou de transaction avec un sink externe. Les rejets locaux n'ont pas de rotation automatique. Le fichier de rejet doit être surveillé et protégé selon la politique de l'équipe.

## 15. Livraison et état d'intégration

L'ingestion semaine 4 est implémentée et testable sans attendre les autres membres : producteur, consumer, contrat machine, fixtures, infrastructure dédiée, tests et preuves. Le dataset volumineux et les fichiers temporaires restent exclus du commit. Le README principal conserve les sections de l'équipe. Aucune capture n'est fabriquée ; les preuves livrées sont les sorties réelles des commandes.

À remettre : ce rapport Markdown, le contrat, les scripts/tests, les preuves et le lien de branche/PR. Pour la suite : configurer le broker du déploiement final, conserver les champs du contrat, dédupliquer event_id, traiter les nulls dans le preprocessing et réaliser le test end-to-end avec l'équipe. Le hash du commit final et l'URL de PR sont fournis dans le compte rendu de livraison, sans auto-fusion dans main.

## Références techniques

- [Confluent Python client : publication et callbacks](https://docs.confluent.io/kafka-clients/python/current/index.html).
- [API Python : poll, flush et confirmations](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html).
- [Apache Kafka : exécution Docker](https://kafka.apache.org/39/getting-started/docker/). La version exacte exécutée ici est attestée séparément dans environment.json et docker_image.txt.
'''
    Path('docs/week4_member2_aya_sdour.md').write_text(report, encoding='utf-8')
    print('Report generated from verified evidence')


if __name__ == '__main__':
    main()
