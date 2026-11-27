# Résilience contrôlée

Le script vérifie le nom et le label Compose du seul conteneur `member2-week6-kafka` avant chaque arrêt/redémarrage. Aucun autre service n’est arrêté. Le timeout producteur est 90 s pour permettre la panne temporaire. Le scénario de démarrage arrête le broker avant la création du producteur; le scénario en cours envoie à 10 événements/s; le lecteur suspendu attend 5 secondes.

|Scénario|ACK|Lus|Manquants|Doublons|Retry file|Retry réseau échant.|Lag max|Lag final|Borne reprise s|Statut|
|---|---|---|---|---|---|---|---|---|---|---|
|unavailable_at_start|100|100|0|0|0|0|0|0|49.93|passed|
|interrupted_during_send|100|100|0|0|0|0|0|0|24.04|passed|
|consumer_paused|100|100|0|0|0|0|100|0|n/a|passed|

La borne de récupération est mesurée entre la demande de redémarrage et le bilan après consommation et capture; elle inclut l’observation, ce n’est pas un RTO serveur précis. Les échantillons de lag absents pendant une panne restent absents, jamais remplacés par un zéro inventé. Le rejeu est vérifié séparément dans integration_tests.txt : Kafka accepte un même lot dans deux exécutions, la déduplication applicative est limitée à son état en mémoire. Aucun exactly-once annoncé.

|Scénario|Arrêt → demande redémarrage s|Erreurs Kafka observées|Connexions échantillonnées|
|---|---|---|---|
|unavailable_at_start|28.34|39|2|
|interrupted_during_send|11.59|9|2|
|consumer_paused|n/a|0|1|

Le délai configuré de pause ne décrit pas toute la durée de panne : commandes Docker, captures et disponibilité du broker ajoutent du temps. Les zéro retries affichés sont les compteurs de file locale et de réémission réseau échantillonnés, pas une absence de tentatives de connexion. Les erreurs et reconnexions restent visibles dans les journaux.


Complément : fermeture réelle du client consommateur après 25 lectures et commit, publication avec ce client fermé, puis création d'une nouvelle instance dans le même groupe Kafka. 100 messages lus, 100 IDs uniques, offset enregistré 25 → 100, lag du groupe 75 → 0, rattrapage et fermeture en 0.234 s. Statut : passed. Preuves : results/consumer_restart.json et consumer_restart_test.txt.
