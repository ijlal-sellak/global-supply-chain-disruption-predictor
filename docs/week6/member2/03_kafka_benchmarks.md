# Benchmarks Kafka réels

Chaque volume reprend les premières commandes distinctes du même CSV DataCo préparé (65 752 lignes). Les 3 profils tournent séquentiellement, avec 2 répétitions et rotation de leur ordre à la deuxième série. Prévalidation avant chronométrage; lectures CSV, validation producteur, JSON, réseau, validation consommateur et fermeture sont incluses dans le débit bout-en-bout. Les consommateurs sont affectés à la partition 0 depuis le watermark initial; aucun ancien message ne compte dans le run. Broker local unique, réplication 1. Les autres applications de la machine restent actives : il ne s’agit pas d’un environnement matériel dédié. Moyennes des P95/P99 de chaque run, et non percentiles globaux des échantillons réunis.

ACK : durée monotone entre appel de publication et callback de livraison. E2E : différence entre sent_ns dans les headers et réception, horloge système commune. La date historique DataCo est exclue. Le callback ACK dépend aussi de la fréquence de poll. Le lag du benchmark est high-watermark moins position lue, pas un offset de groupe validé. CPU/RAM = processus Python producteur + consommateur + validation, pas le conteneur Kafka; les statistiques CPU peuvent dépasser 100 % sur plusieurs cœurs. Retries locaux de file et txretries librdkafka échantillonnés sont séparés; zéro txretries ne veut pas dire zéro reconnexion. Les petits runs peuvent finir avant une dernière remontée statistique.

|Profil|Volume|Répétitions|Débit moyen e/s|P95 ACK ms|P95 E2E ms|P99 E2E ms|Manquants|Doublons|
|---|---|---|---|---|---|---|---|---|
|baseline|100|2|132.54|523.5|533.56|536.81|0|0|
|reliability|100|2|92.7|813.0|817.22|821.3|0|0|
|throughput|100|2|68.73|1148.4|1161.5|1166.24|0|0|
|baseline|1000|2|487.17|828.0|858.14|887.28|0|0|
|reliability|1000|2|474.13|492.5|511.12|539.7|0|0|
|throughput|1000|2|452.51|484.87|480.46|515.99|0|0|
|baseline|10000|2|416.14|132.5|238.87|536.53|0|0|
|reliability|10000|2|451.06|414.0|575.64|721.27|0|0|
|throughput|10000|2|294.95|117.87|759.08|2861.38|0|0|
|baseline|50000|2|329.41|15609.5|18656.8|20504.14|0|0|
|reliability|50000|2|273.86|5070.0|10131.78|10996.61|0|0|
|throughput|50000|2|360.91|47.0|80.36|222.35|0|0|

24/24 runs PASS, 366,600 acquittements cumulés. Les mêmes IDs sont rejoués entre runs, sans les présenter comme de nouvelles commandes uniques.
