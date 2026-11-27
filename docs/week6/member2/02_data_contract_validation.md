# Contrat Kafka–Spark

Le schéma métier `ingestion/schemas/order_event.schema.json` est inchangé.
Les 16 champs de premier niveau attendus par Spark sont présents :

|Champs|JSON|Spark|Nullabilité producteur|
|---|---|---|---|
|order_id, event_id|string|StringType|non|
|event_time, ingestion_time|string ISO 8601|StringType puis timestamp|non|
|order_time, shipping_time|string ISO 8601|StringType puis timestamp|oui|
|actual_shipping_days, scheduled_shipping_days|number|DoubleType|oui, sinon ≥ 0|
|delay_days, delay_hours|number|DoubleType|oui, valeurs finies|
|late_delivery_risk|integer|IntegerType|oui, sinon 0 ou 1|
|delivery_status, shipping_mode, destination_country, destination_region, market|string|StringType|oui|

Tous ces noms sont obligatoires même lorsque leur valeur peut être nulle.
`_metadata` est facultatif, version `1.0`; Spark l'ignore. Les champs
supplémentaires sont rejetés. Aucun nouvel attribut métier n'est introduit.
`run_id` et `sent_ns` sont des **en-têtes Kafka** optionnels, hors JSON.

L'identifiant reste `dataco-order-{order_id}` et constitue la clé Kafka.
Les contrôles historiques imposent les dates calendaires valides,
`ingestion_time` en UTC, `event_time == shipping_time`, l'ordre temporel
commande/expédition et la cohérence des durées/délais quand renseignés.
La préparation DataCo garde une commande par Order Id : elle représente
des commandes, pas toutes les lignes articles. Le remplissage historique
de labels absents par 0 reste une limite de la préparation initiale.

Référence Membre 3 : `streaming/schema.py` et `streaming/transformations.py`
du commit `699a2e6`, copiés uniquement comme fixtures de test. La branche
main auditée n'avait pas encore les composants collectifs de streaming.
`python -m ingestion.contract_week6 --output tmp/contract.json` vérifie
automatiquement noms, types et possibilité de nulls, sans PySpark.
Le résultat exécuté est `results/spark_static_contract.json` : PASS.

La nullabilité Spark est plus permissive : les identifiants sont nullable
dans son schéma; le producteur reste volontairement plus strict. Les
catégories historiques libres ne sont pas remplacées par des listes
inventées. Les timestamps DataCo sans fuseau sont interprétés en UTC
dans le test local; cette convention doit être confirmée collectivement.

Le contrôle runtime optionnel utilise les mêmes `from_json` et
`clean_events`, en local, sans modifier le service du Membre 3. Son résultat
est PASS sur 100 événements synthétiques sous PySpark 4.3.0 et Java 21;
voir `results/spark_runtime_synthetic_contract.json`. Le contrôle complémentaire
sur DataCo est consigné dans `results/spark_runtime_contract.json`. Il ne démontre pas
à lui seul une ingestion Kafka–Spark–HDFS de bout en bout.

Un événement réel préparé, ne contenant pas de noms, emails ou adresses
de clients, est conservé dans `results/real_event_example.json`.
