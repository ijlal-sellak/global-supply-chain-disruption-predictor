# Contrat Kafka DataCo — membre 2, semaine 4

## Compatibilité et version

Topic métier conservé : `supply_chain_events`. Valeur : objet JSON UTF-8, clé Kafka : octets UTF-8 de `event_id`. Aucun renommage des seize champs historiques. `streaming/schema.py::EVENT_SCHEMA` et les transformations Spark restent inchangés. Le producteur ajoute seulement `_metadata`, ignoré par le schéma Spark explicite.

Version émise : `_metadata.schema_version = "1.0"`, source `dataco-historical-replay`. Les anciens événements sans `_metadata` restent acceptés comme version historique compatible. Une version déclarée différente est refusée. Un changement de type, de sens ou de nom exige une nouvelle version majeure et une migration coordonnée, éventuellement un nouveau topic ; il ne doit pas être imposé aux consommateurs existants.

Schéma machine : `ingestion/schemas/order_event.schema.json` (JSON Schema draft 2020-12). `ingestion.contract.validate_event` complète le schéma avec vérification des dates calendaires, nombres finis, UTC de l'ingestion et cohérence des identifiants. Utiliser les deux validations ensemble.

## Champs

Tous les champs historiques ci-dessous doivent être présents dans le JSON publié. Les valeurs nullables sont explicitement `null`, jamais les chaînes `"NaN"`, `"None"` ou un nombre non fini.

| Champ | Type JSON | Nullable | Origine et règle |
|---|---|---|---|
| `order_id` | string | non | DataCo Order Id, chiffres uniquement |
| `event_id` | string | non | `dataco-order-` suivi exactement de `order_id` |
| `event_time` | string ISO 8601 | non | Shipping time historique conservé |
| `order_time` | string ISO 8601 | oui | Date de commande DataCo |
| `shipping_time` | string ISO 8601 | oui | Date d'expédition DataCo |
| `ingestion_time` | string ISO 8601 UTC | non | Heure d'émission, suffixe `Z` ou `+00:00` |
| `actual_shipping_days` | number | oui | Durée réelle, >= 0 |
| `scheduled_shipping_days` | number | oui | Durée planifiée, >= 0 |
| `delay_days` | number | oui | Différence des durées calculée à la préparation |
| `delay_hours` | number | oui | `delay_days * 24` à la préparation |
| `late_delivery_risk` | integer 0/1 | oui | Cible historique ; aucune imputation nouvelle par le producteur |
| `delivery_status` | string non vide | oui | Résultat historique de livraison |
| `shipping_mode` | string non vide | oui | Niveau de service DataCo |
| `destination_country` | string non vide | oui | Order Country |
| `destination_region` | string non vide | oui | Order Region |
| `market` | string non vide | oui | Market |
| `_metadata` | object | absent accepté | Métadonnées techniques version/source, toujours émises par le nouveau producteur |

Les noms sont en snake_case. Les champs inconnus sont refusés par le validateur wire ; la préparation CSV utilise une liste blanche et ne copie jamais les colonnes client, adresse ou paiement. Les blancs des champs métier optionnels deviennent `null`. Un identifiant d'événement absent du CSV est dérivé de l'identifiant de commande ; un identifiant fourni mais incohérent est rejeté.

Les timestamps historiques restent sans fuseau lorsque DataCo n'en fournit pas, par exemple `2017-01-03T12:00:00`. Ne pas leur ajouter artificiellement `Z`. Les timestamps avec offset sont également acceptés. La conversion Spark dépend du fuseau de session : UTC dans le smoke test n'établit pas le fuseau réel de la source.

## Sémantique, ordre et rejeu

La préparation existante réduit les lignes d'articles à une ligne par commande, retenue selon la date d'expédition. `event_id` est stable entre relances ; `ingestion_time` est renouvelé à chaque émission. La clé conserve l'affinité de partition tant que la topologie du topic reste stable. L'ordre Kafka est garanti par partition, pas globalement.

Le producteur demande `acks=all` et l'idempotence du client. Celle-ci couvre les retries d'une session, **pas le rejeu du CSV après redémarrage**. Il n'existe pas de checkpoint de reprise dans ce composant : le downstream doit dédupliquer selon `event_id` et sa politique de conservation. Les confirmations Kafka ne prouvent pas une écriture dans PostgreSQL.

`--max-events`/`--limit` limite les lignes examinées, rejets inclus. `0` ne traite aucune ligne, comme dans l'ancien producteur. `--rate 0` enlève la temporisation. Le débit est une consigne maximale entre envois ; validation, démarrage et flush réduisent le débit confirmé de bout en bout.

## Rejets et erreurs

Une ligne invalide produit uniquement `{ "row": ..., "reason": ... }` dans le fichier de rejet local, jamais son payload ou les valeurs incorrectes. Le fichier est ajouté en append. Les autres lignes continuent. Les logs applicatifs sont structurés JSON ; librdkafka peut écrire ses diagnostics techniques sur stderr.

Statistiques distinctes : lignes lues/validées/rejetées, messages enqueued/confirmed, erreurs d'enqueue/de livraison, retries locaux et messages pending. Les retries réseau et la reconnexion sont gérés par librdkafka avec backoff et délai de livraison ; le compteur `retries` concerne uniquement une file locale pleine. Pas de republication manuelle d'un message déjà accepté par le client.

Codes de sortie : 0 = terminé (éventuellement avec rejets explicitement comptés), 1 = échec technique ou livraison incomplète, 130 = arrêt contrôlé. `Ctrl+C`, SIGTERM ou `--stop-file` arrêtent les nouveaux envois puis tentent de vider la file avec un délai borné. Toujours vérifier les statistiques, même après un code 0.

## Intégration Spark et limites métier

Le consommateur Spark garde ses champs actuels. Les quatre champs de features catégorielles et `scheduled_shipping_days` sont préservés ; leur éventuelle valeur nulle reste à traiter par le preprocessing original. La cible peut être nulle à l'inférence, mais ne doit pas être utilisée telle quelle pour un entraînement supervisé.

DataCo ne fournit pas de perturbations portuaires réelles, de suivi de navires ou d'événements live. `delay_hours` est une différence dérivée, pas un horodatage d'arrivée mesuré. `shipping_mode` ne signifie pas mer/air/rail. `delivery_status`, durées réelles et cible sont des résultats historiques, pas des features disponibles à la création de commande. Les anciens noms `shipment_id`, `origin_country`, `transport_mode`, `disruption_type` ne sont pas inventés.

La préparation historique `prepare_data.py` remplit les labels manquants avec 0 ; elle est conservée et cette limitation ne peut pas être corrigée rétroactivement à partir du CSV préparé seul. Le nouveau producteur conserve les valeurs manquantes qu'il reçoit.
