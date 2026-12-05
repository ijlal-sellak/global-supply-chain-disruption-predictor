# Démonstration du pipeline — aya — semaine 7

Contribution : **aya**, Membre 2. Exécution réelle du 5 décembre 2026.
Cette démonstration complète le test initial de semaine 7 sans modifier ses
preuves historiques ni les contributions des autres membres.

## Résultat réel

Dix commandes DataCo supplémentaires, dont les IDs étaient absents du registre,
ont été envoyées sur le broker isolé de semaine 7. Le job Spark a repris le
checkpoint `week7-final-20261204` en mode continu avec le même modèle.

| Contrôle | Résultat |
|---|---|
| Total avant | 1 110 prédictions, 440 à risque |
| Messages Kafka supplémentaires lus | 10 IDs distincts, offsets 1 122 à 1 131 |
| Micro-batch Spark | batch 4 : 10 acceptés, 0 rejeté, 0 doublon |
| HDFS | fichiers bronze et silver vérifiés pour le batch 4 |
| PostgreSQL | les 10 IDs présents avec leurs prédictions |
| Dashboard après | 1 120 prédictions, 446 à risque, soit 39,8 % |
| Spark | application en état RUNNING au contrôle |

## Incident et vérification

Le producteur a signalé une expiration des accusés de réception : **0 confirmé,
10 erreurs de livraison**. Ce résultat est conservé dans `producer.json` et n'est
pas présenté comme un succès d'accusé de réception. Une lecture Kafka séparée a
retrouvé exactement les dix IDs, déjà enregistrés aux offsets attendus. Aucun
message n'a été republié. Le micro-batch, PostgreSQL et le dashboard ont ensuite
confirmé leur traitement. Le démarrage était lent sur la machine peu disponible
en mémoire ; la durée enregistrée du micro-batch est de 155,54 secondes.

## Preuves

- [Vérification finale des IDs, de HDFS et de PostgreSQL](evidence/demo_20261205/result.json)
- [Statistiques producteur, y compris l'expiration](evidence/demo_20261205/producer.json)
- [Lecture Kafka indépendante](evidence/demo_20261205/kafka_recovery_check.json)
- [Micro-batch Spark](evidence/demo_20261205/batch_4.json)
- [Capture du dashboard à cette étape](evidence/demo_20261205/dashboard.png)
- [Capture de Spark actif](evidence/demo_20261205/spark.png)
- [Empreintes des captures](evidence/demo_20261205/screenshots.json)

Ces captures précèdent le changement de frontend. La nouvelle interface fournie
par aya, ses huit contrôles navigateur et ses captures bureau/mobile sont dans
[la validation du frontend](04_dashboard_frontend.md).

## Commandes principales exécutées

Depuis le clone `global-supply-chain-week7-final` :

```powershell
git branch --show-current
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/start_all.ps1
.venv/Scripts/python.exe -m ingestion.producer --input tmp/week7/demo-20261205T103941Z/events.jsonl --bootstrap-servers 127.0.0.1:39092 --topic supply_chain_events --max-events 10 --rate 2 --profile throughput --quiet --deduplicate --run-id demo-20261205T103941Z --stats tmp/week7/demo-20261205T103941Z/producer.json --rejects tmp/week7/demo-20261205T103941Z/rejects.jsonl
```

Le lancement Spark utilisait `spark-submit`, le modèle
`tmp/week7/models/week7-full-20261204/random_forest`, le run existant et un dossier
de preuves temporaire séparé. Il n'utilisait pas `--available-now` : le traitement
restait actif pour la démonstration. Ne pas relancer la publication ci-dessus
sur la pile existante : les dix événements y sont déjà présents.

Les données temporaires, profils de navigateur, secrets, environnements virtuels
et données brutes restent locaux. Les preuves utiles et les captures sont publiées.

## Attribution Git

Le nom configuré pour les nouveaux commits de ce clone est `aya`, avec l'adresse
Git déjà utilisée. `.mailmap` associe cette adresse au nom `aya` pour les outils
Git qui prennent en charge cette correspondance. Les anciens objets de commit
conservent leur auteur original ; aucun historique n'est réécrit. L'affichage
GitHub dépend aussi du compte lié à cette adresse. Les auteurs et crédits des
autres membres sont préservés.
