# Contrat de données v1 — Membre 2, semaine 5

## Rectification et provenance

Le travail précédent a été retrouvé dans `C:/Users/sdour/Documents/global-supply-chain-team`,
commit `ffab115544ab011ad086d3f7e403722943dc2099`. Cette copie reste en lecture seule.
Les sections suivantes définissent le contrat effectivement réutilisé. L'ancien
constat de blocage est conservé en fin de document comme historique, et est levé.

Schéma machine inchangé : `ingestion/schemas/order_event.schema.json`.
Validation complémentaire : `ingestion/contract.py`. Les seize champs historiques
sont obligatoires en JSON, y compris ceux dont la valeur peut être `null`.

## Champs réellement utilisés

| Champ JSON | Type | Nullable | Origine DataCo / règle |
| --- | --- | --- | --- |
| `order_id` | string | non | `Order Id`, chiffres uniquement |
| `event_id` | string | non | exactement `dataco-order-` + `order_id` |
| `event_time` | string ISO 8601 | non | copie de `shipping_time` |
| `order_time` | string ISO 8601 | oui | `order date (DateOrders)` |
| `shipping_time` | string ISO 8601 | oui | `shipping date (DateOrders)` |
| `actual_shipping_days` | number | oui | `Days for shipping (real)`, >= 0 |
| `scheduled_shipping_days` | number | oui | `Days for shipment (scheduled)`, >= 0 |
| `late_delivery_risk` | integer 0/1 | oui | `Late_delivery_risk`, ni booléen ni token JSON flottant |
| `delivery_status` | string non vide | oui | `Delivery Status` |
| `shipping_mode` | string non vide | oui | `Shipping Mode` |
| `destination_country` | string non vide | oui | `Order Country` |
| `destination_region` | string non vide | oui | `Order Region` |
| `market` | string non vide | oui | `Market` |
| `delay_days` | number | oui | durée réelle moins durée planifiée |
| `delay_hours` | number | oui | `delay_days * 24` |
| `ingestion_time` | string ISO 8601 UTC | non | métadonnée technique existante |
| `_metadata` | object | absence admise | si présent : version `1.0`, source `dataco-historical-replay` |

Aucun nouveau champ métier. Les propriétés inconnues du JSON sont refusées.
La préparation CSV applique la liste blanche existante, élimine les colonnes
client/adresse/paiement et convertit les blancs optionnels en `null`.

## Dates et cohérence

Dates calendaires valides au format `YYYY-MM-DDTHH:MM:SS`, fractions et offsets
optionnels. Les dates DataCo sans fuseau restent sans fuseau ; ne pas leur inventer
un UTC. `ingestion_time` impose `Z` ou `+00:00`. La session Spark décide de
l'interprétation des dates historiques naïves.

Lorsque les valeurs sont disponibles : `event_time == shipping_time`, expédition
postérieure ou égale à la commande, mêmes conventions de fuseau pour comparaison,
`delay_days == actual_shipping_days - scheduled_shipping_days` et
`delay_hours == delay_days * 24` (tolérance numérique 1e-9). Les avances de livraison
produisent des délais négatifs valides ; seules les durées réelles/planifiées sont
non négatives. NaN et infinis sont rejetés. Aucune règle nouvelle ne déduit le label
du statut ou du retard : cela pourrait altérer la sémantique du dataset.

Les 65 752 événements du CSV préparé retrouvé passent ces règles : voir
`evidence/source_audit.json`. Le CSV brut n'est pas présent : le mapping est établi
à partir du script de préparation historique et du CSV préparé, pas d'un nouvel
audit indépendant de la source brute.

## Identité, doublons et reproductibilité

Granularité historique : une commande, après réduction des lignes d'articles par
`prepare_data.py`. L'ID ne dépend ni du temps d'ingestion ni de la graine ni de la
position de ligne. La préparation historique est conservée à l'identique ; son
choix entre plusieurs lignes de même date n'offre pas de garantie supplémentaire.

`validate_events` garde la première occurrence valide de chaque ID. Une répétition
du même contenu métier donne `event_id: duplicate` ; un contenu différent donne
`event_id: conflicting duplicate`. L'heure d'ingestion et `_metadata` sont exclus
de la comparaison. Un événement rejeté ne réserve pas l'ID. Déduplication en mémoire
par exécution, pas de registre persistant inter-exécutions.

Le producteur conserve le rejeu historique par défaut ; `--deduplicate` active le
même contrôle avant publication. Les retries Kafka restent idempotents dans une
session, sans promesse exactly-once après redémarrage. Le downstream doit définir
sa propre déduplication persistante ; le Spark existant ne la garantit pas.

JSONL : validation stricte sans conversion silencieuse des types ni remplacement
des timestamps. CSV : normalisation historique et heure d'ingestion renouvelée.
La sélection et les rejets sont reproductibles ; les octets du CSV converti ne
le sont pas à cause de cette heure technique. Les fixtures JSONL sont entièrement
reproductibles (`week5_samples --seed 42`) et déclarées synthétiques.

## Transport et compatibilité du Membre 3

Topic métier inchangé : `supply_chain_events`. Clé Kafka : `event_id` UTF-8 ; valeur :
objet JSON UTF-8. Tests réels exclusivement sur `supply_chain_week5_test`.
`streaming/schema.py` définit les mêmes seize champs : string, DoubleType pour les
quatre nombres, IntegerType pour le label. `_metadata` est ignoré par ce schéma
explicite. Comparaison statique AST réussie ; aucun runtime Spark/HDFS exécuté.

Le contrat ML mentionne `order_item_quantity`, absent du payload historique : il
n'est pas ajouté. Les résultats historiques de livraison ne deviennent pas des
features disponibles à la commande. La préparation remplit historiquement les
labels absents avec 0 ; cette limitation est conservée et documentée.

---

## Historique : audit initial limité au squelette (blocage levé)

Audit du 21 novembre 2026, Membre 2, branche `feature/member2-week5`.

Ce document ne définit pas encore un contrat exploitable. Le dépôt au commit
`a2e432f6cc43b6c4fbf8eded0b8bb55eeadd911f` ne contient ni données DataCo,
ni scripts d'ingestion, ni schéma Spark, ni contrat antérieur.

## Éléments à récupérer avant implémentation

| Élément du contrat | Preuve nécessaire | Statut |
| --- | --- | --- |
| Champs obligatoires, types et nullabilité | En-tête DataCo et préparation existante | Indéterminé |
| Timestamps, format et fuseau | Exemples réels et parsing Spark | Indéterminé |
| Identifiants et granularité d'un événement | Clés source et mapping existant | Indéterminé |
| Contraintes métier | Données et règles des semaines précédentes | Indéterminé |
| Schéma JSON Kafka et topic de production | Producteur et consommateur Spark du Membre 3 | Indéterminé |

## Stratégie à valider après récupération

Conserver l'identifiant existant s'il identifie bien un événement à la granularité
source. Sinon, définir une dérivation déterministe à partir des clés source
confirmées, avec sérialisation canonique documentée. Ne pas utiliser la position
de ligne, l'heure d'exécution ou un UUID aléatoire pour un identifiant stable.
Ne pas ajouter de champ au payload avant vérification du consommateur Spark.

Distinguer les répétitions exactes d'un même identifiant des conflits où un même
identifiant porte des contenus différents. Documenter la portée de déduplication
(fichier, exécution ou historique persistant) et ne pas promettre une garantie
exactly-once avec un simple contrôle en mémoire.

Ces principes sont des propositions, pas le contrat actuel du projet.
Les champs métier ne sont volontairement pas inventés.
