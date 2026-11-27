# Configuration et optimisation

|Profil|acks / idempotence|Différences explicites|But|
|---|---|---|---|
|A baseline|all / true|défauts librdkafka|configuration semaine 5|
|B reliability|all / true|in-flight 1, linger 5 ms|sérialisation des requêtes|
|C throughput|all / true|in-flight 5, linger 20 ms, batch 131072, lz4|batching et compression|

Configuration retenue pour ces charges locales : **throughput**, selon le débit moyen à 50,000 événements parmi les profils sans échec. Le profil est demandé explicitement via `--profile`; le défaut historique baseline reste inchangé pour éviter une modification silencieuse des usages existants. Ce choix ne prouve pas une supériorité universelle et devra être réévalué sur le cluster collectif.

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

Les trois profils sont acceptés par confluent-kafka 2.16.2 et exécutés réellement. Le timeout de livraison des benchmarks est uniformément 60 s (contre 30 s par défaut CLI), afin que la comparaison ne favorise pas un profil. Le plafond de retry local reste distinct des retries réseau internes. `acks=all` sur un seul broker n’offre pas la tolérance à la perte d’un nœud d’un cluster répliqué. Référence des paramètres : [configuration officielle librdkafka](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md).
