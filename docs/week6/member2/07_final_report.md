# Livrable Semaine 6 — Membre 2 : Industrialisation, optimisation et résilience de la couche d’ingestion Kafka

Auteur : **Aya Sdour** — Global Supply Chain Disruption Predictor.

## 1. Résumé exécutif

24/24 benchmarks réussis, 366,600 publications acquittées cumulées. Le producteur existant est instrumenté, une DLQ durable est ajoutée, les contrôles de contrat et de reprise sont automatisés. Les résultats sont mesurés localement; les limites collectives restent explicites.

## 2. Contexte du projet

Global Supply Chain Disruption Predictor : ingestion DataCo vers Kafka puis Spark, stockage et exploitation analytique. Cette livraison couvre seulement la responsabilité de Aya Sdour, Membre 2.

## 3. Objectifs de la semaine 6

Industrialiser sans réécrire : augmenter les volumes vérifiés, distinguer ACK et consommation, mesurer les latences, tester les pannes et isoler les données invalides. Préparer une intégration Git contrôlée et une démonstration reproductible.

## 4. Réutilisation des acquis

Préparation DataCo, contrat JSON 1.0, identifiant stable, validation de dates/domaines, déduplication par run, retries de file, arrêts propres et 67 tests historiques conservés. Les commandes sont les 65 752 commandes préparées historiquement, pas un nouveau dataset métier.

## 5. Audit du repository

# Audit — Membre 2, semaine 6

Auteur : Aya Sdour. Audit du 27 novembre 2026.

Le dépôt local existant était propre sur `feature/member2-week5`, commit
`f0debbd`. `origin/main` reste le squelette `a2e432f`; la branche distante
semaine 5 pointe sur `699a2e6` et contient également les composants des autres
membres. La branche `feature/kafka-ingestion` n'existe pas sur origin.
La récupération distante a utilisé une profondeur de 1 après un premier
fetch interrompu; l'historique distant consultable est donc limité.

`feature/member2-week6` part de `origin/main`. Reprise contrôlée des scripts,
contrat, fixtures synthétiques et 67 tests Membre 2 de la semaine 5, ainsi
que du README, compose isolé et test Spark historiques. Aucun composant
Spark, ML, HDFS, PostgreSQL ou Dashboard n'est modifié. Le CSV de 65 752
commandes présent sur la branche distante n'est pas importé dans Git;
la copie locale préparée reste une entrée externe en lecture seule.

Acquis : préparation DataCo, identifiants stables `dataco-order-{order_id}`,
contrat JSON, validation des dates/domaines, déduplication par exécution,
producteur confluent-kafka avec acquittements, retries bornés de file locale,
arrêt propre, consommateur de contrôle et round-trip semaine 5.
Les scripts producer/contract/validate_events et les tests semaine 5 n'ont
aucune différence entre la branche locale et la branche distante.

Référence exécutée avant modification fonctionnelle : **67 tests PASS**
en 23,09 secondes, voir `results/baseline_tests.txt`.

Environnement : Windows, Python 3.12.0, Git 2.47.1, Docker 28.3.2,
Compose 2.38.2, confluent-kafka 2.16.2, pytest 8.4.2.
Environnement Python réutilisé : `tmp/week5-venv` (dépendances système
héritées, limite de reproductibilité). Environ 46 Go libres sur C:.
Docker Desktop initialement arrêté a été démarré. Les conteneurs des
autres projets sont conservés. GitHub CLI absent; Git Credential Manager
référence le compte ay0788, sans exposition de credentials.

Manques à combler : benchmarks comparables, latences techniques, profils
producteur, DLQ durable, injection de pannes isolée, preuves actualisées,
contrat Spark indépendant et rapport semaine 6. Les captures historiques
de documents rendus ne seront pas présentées comme captures graphiques
authentiques de la semaine 6.


## 6. Environnement technique

Windows, Python 3.12, Docker Desktop Linux, Apache Kafka 4.4.0, confluent-kafka 2.16.2. Broker isolé 127.0.0.1:29092, un nœud et une partition par topic. Environnement Python historique réutilisé; les versions exactes sont enregistrées dans results/environment.json. Les services tiers présents sont laissés actifs.

## 7. Architecture de l’ingestion

```mermaid
flowchart LR
  DataCo[CSV préparé] --> Validation
  Validation --> Producer[producer.py existant]
  Producer --> Kafka[Kafka isolé semaine 6]
  Kafka --> Check[Consommateur de contrôle]
  Validation --> DLQ[Journal durable puis DLQ]
  Producer --> Metrics[ACK et statistiques]
  Check --> Metrics
```

## 8. Méthodologie des benchmarks

Chaque volume reprend les premières commandes distinctes du même CSV DataCo préparé (65 752 lignes). Les 3 profils tournent séquentiellement, avec 2 répétitions et rotation de leur ordre à la deuxième série. Prévalidation avant chronométrage; lectures CSV, validation producteur, JSON, réseau, validation consommateur et fermeture sont incluses dans le débit bout-en-bout. Les consommateurs sont affectés à la partition 0 depuis le watermark initial; aucun ancien message ne compte dans le run. Broker local unique, réplication 1. Les autres applications de la machine restent actives : il ne s’agit pas d’un environnement matériel dédié. Moyennes des P95/P99 de chaque run, et non percentiles globaux des échantillons réunis.

ACK : durée monotone entre appel de publication et callback de livraison. E2E : différence entre sent_ns dans les headers et réception, horloge système commune. La date historique DataCo est exclue. Le callback ACK dépend aussi de la fréquence de poll. Le lag du benchmark est high-watermark moins position lue, pas un offset de groupe validé. CPU/RAM = processus Python producteur + consommateur + validation, pas le conteneur Kafka; les statistiques CPU peuvent dépasser 100 % sur plusieurs cœurs. Retries locaux de file et txretries librdkafka échantillonnés sont séparés; zéro txretries ne veut pas dire zéro reconnexion. Les petits runs peuvent finir avant une dernière remontée statistique.

## 9. Résultats expérimentaux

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

![Débits mesurés](figures/throughput_comparison.png)

![Latences P95 et P99](figures/latency_comparison.png)

![Taux de non-livraison](figures/error_rate_comparison.png)

## 10. Comparaison des configurations Kafka

Configuration retenue pour ces charges locales : **throughput**, selon le débit moyen à 50,000 événements parmi les profils sans échec. Le profil est demandé explicitement via `--profile`; le défaut historique baseline reste inchangé pour éviter une modification silencieuse des usages existants. Ce choix ne prouve pas une supériorité universelle et devra être réévalué sur le cluster collectif.

## 11. Analyse de la latence et du débit

Le débit observé inclut la validation Python des deux côtés. Il ne mesure donc pas la capacité maximale du broker seul. La sérialisation des requêtes du profil reliability peut ralentir les charges fortes. Le batching/compression introduit un délai volontaire et ne garantit pas un gain lorsque le CPU de validation limite le débit. Deux répétitions donnent un aperçu de la variabilité, pas un intervalle de confiance robuste.

## 12. Gestion des interruptions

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


## 13. Mécanismes de récupération

```mermaid
flowchart LR
  Send[Publication] --> Queue[File librdkafka]
  Queue -->|broker disponible| Ack[ACK]
  Queue -->|indisponible| Retry[Backoff et reconnexion]
  Retry --> Queue
  Retry -->|timeout dépassé| Failure[Erreur de livraison visible]
  Failure --> Replay[Rejeu explicite avec ID stable]
```

```mermaid
sequenceDiagram
  participant P as Producteur
  participant K as Broker isolé
  participant C as Consommateur
  P->>K: Publication avant panne
  Note over K: arrêt contrôlé
  P->>P: attente, retry, timeout borné
  Note over K: redémarrage
  P->>K: livraison des messages en attente
  K->>C: rattrapage
  C->>C: contrôle IDs et lag final
```

## 14. Dead Letter Queue

# DLQ et reprise durable

Activation explicite sur le producteur existant : `--dlq-topic
supply_chain_week6_dlq --dlq-journal tmp/member2/dlq.jsonl`. Le comportement
historique sans DLQ reste disponible. Les topics partagés ne changent pas.

Chaque rejet est enregistré et synchronisé sur disque **avant** sa
publication Kafka : rejection_id UUID, event_id lorsqu'il est valide,
timestamp UTC, motif sans valeur sensible, type, topic source, run_id,
version 1.0 et numéro de ligne. Le payload complet n'est conservé que si
le contrat le valide (par exemple un doublon); les objets invalides ou
JSON malformés sont omis explicitement pour éviter de conserver des secrets.
Le fichier CSV d'entrée reste nécessaire pour reconstruire les rejets
de préparation dont le payload n'a pas été normalisé.

```mermaid
flowchart LR
  Input[CSV ou JSONL] --> Validation
  Validation -->|valide| Normal[Topic normal]
  Validation -->|invalide| Journal[JSONL local + fsync]
  Journal --> Kafka[Topic DLQ isolé]
  Kafka -->|ACK| Sidecar[Journal des IDs acquittés]
  Journal -->|absence ACK| Replay[Reprise explicite]
  Replay --> Kafka
```

Reprise après panne :

```powershell
python -m ingestion.dlq --journal tmp/member2/dlq.jsonl --bootstrap-servers 127.0.0.1:29092 --topic supply_chain_week6_dlq
```

Le journal d'ACK est séparé par destination broker/topic. Une seconde
reprise ignore les rejets déjà acquittés. Les fichiers sont append-only,
jamais supprimés automatiquement. La commande doit fonctionner avec un
seul écrivain par journal; le lancement simultané de deux reprises n'est
pas supporté. Une ligne finale partiellement écrite exige une réparation
manuelle contrôlée; le script échoue au lieu de l'ignorer silencieusement.

Garantie : au moins une fois. Une panne entre ACK Kafka et écriture de
l'ACK local peut provoquer un doublon DLQ; le consommateur doit utiliser
rejection_id. Aucune transaction atomique disque/Kafka, aucun exactly-once
de bout en bout, aucune protection contre la perte du disque local.
Un disque plein provoque une erreur visible du producteur : il ne doit
pas perdre silencieusement les rejets. Le statut `dlq_durable_fallback`
indique les rejets encore non confirmés, même si les événements valides
ont été livrés. `--dry-run` ne contacte pas Kafka mais conserve les rejets
localement lorsque la DLQ est demandée.

Tests : JSON malformé, champ obligatoire/ID absent, type incorrect,
label hors domaine, date impossible, champ hors contrat, événement valide
après rejets, panne réelle sur endpoint indisponible et reprise après
retour vers le broker. Résultats dans `results/integration_tests.txt`.


## 15. Déduplication et rejeu

La clé event_id est stable mais Kafka ne supprime pas automatiquement deux publications métier faites dans deux sessions. EventValidator rejette les IDs déjà vus dans le même état mémoire. La reprise DLQ utilise rejection_id et un sidecar durable d’ACK. Pour une déduplication collective après redémarrage, prévoir un état durable ou une contrainte au stockage, avec le membre responsable.

## 16. Compatibilité Kafka–Spark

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


## 17. Observabilité

Logs JSON avec run_id, compteurs distincts read/validated/enqueued/confirmed/rejected, erreurs, retries locaux et statistiques réseau. Les succès individuels peuvent être masqués par --quiet. Les callbacks de livraison restent actifs. monitor_lag.py lit les offsets de groupes existants; un groupe sans offset affiche null.

```mermaid
flowchart LR
  JSON[JSON métier 1.0 inchangé] --> Schema[EVENT_SCHEMA Membre 3]
  Schema --> Parse[from_json FAILFAST]
  Parse --> Clean[clean_events inchangé]
  Clean --> Future[Intégration collective HDFS et ML]
```

## 18. Tests automatisés

|Preuve|Résultat|
|---|---|
|baseline_tests.txt|67 passed in 23.09s|
|unit_tests.txt|90 passed, 7 skipped in 6.29s|
|integration_tests.txt|4 passed in 8.18s|
|consumer_restart_test.txt|1 passed in 6.53s|
|load_tests.txt|1 passed in 198.57s (0:03:18)|

Résilience : 3/3 scénarios PASS

PySpark runtime : passed, 100 lignes, version 4.3.0.

## 19. Difficultés rencontrées

Sandbox Windows nécessitant des commandes autorisées; Docker initialement arrêté; fetch initial sans progression; main encore limité au squelette; GitHub CLI absent; commit d’offset auxiliaire du premier smoke en erreur malgré 100 messages livrés; course de propagation des métadonnées à la création de la DLQ, corrigée par attente bornée; ressources partagées et latences variables. ReportLab/Pillow ont été contraints à des versions compatibles après un premier conflit. pip check signale aussi des dépendances ML héritées hors périmètre (torch/huggingface), non modifiées; la CI utilise une installation propre des seules dépendances ingestion. Ces difficultés ne sont pas masquées par des chiffres inventés.

## 20. Solutions apportées

Réutilisation du dépôt propre, branche créée depuis origin/main, import sélectif Membre 2, broker dédié, capture native Windows, comparaison par watermarks et IDs, mesures archivées et API GitHub authentifiée en mémoire sans journaliser les credentials.

## 21. Captures d’écran commentées

Les PNG screenshots/ proviennent de Graphics.CopyFromScreen. Les captures results_1000, results_10000, results_50000 montrent la lecture des résultats réels dans PowerShell; les autres photographient l’exécution. Certaines premières captures montrent un écran partiellement défilé : elles ne remplacent pas les fichiers JSON complets. Les graphiques figures/ sont des tracés de données, jamais qualifiés de captures.

![Résultats réels à 50 000 événements](screenshots/results_50000.png)

![Tests unitaires finaux](screenshots/102_final_tests.png)

## 22. Commandes exécutées

Voir commands_executed.md et ingestion/README.MD. Les sorties baseline, unitaires, intégration, charge, résilience et Spark sont conservées dans results/. Les gros datasets, journaux temporaires et environnements ne sont pas versionnés.

## 23. Fichiers créés et modifiés

Producteur/validation : instrumentation et routage DLQ rétrocompatibles. Nouveaux modules metrics, benchmark, benchmark_suite, dlq, resilience, monitor_lag et contract_week6. Tests Membre 2 distincts, fixtures de référence Spark, compose dédié, helpers de capture et génération de rapport. Documentation et preuves sous docs/week6/member2. .gitignore renforcé; nouveau workflow CI Membre 2. Aucun code applicatif des autres membres modifié.

## 24. Contributions GitHub

Branche `feature/member2-week6`. [Pull Request fonctionnelle #1](https://github.com/ay0788/global-supply-chain-disruption-predictor/pull/1) fusionnée : **True**, le 2026-11-27T20:56:31Z. Commit de fusion `52c51efd2f639a6b67e9cac528a6a77343d643db`, vérifié sur main locale (`52c51efd2f639a6b67e9cac528a6a77343d643db`). La CI GitHub a validé le SHA `54df3d3359fa7790f1bb667a08fa0f750659d6b7`. Les preuves de ce contrôle sont dans results/git_delivery.json et screenshots/103_github_primary_merge.png. Le contrôle complémentaire de fermeture/réouverture du consommateur et ce reçu sont publiés dans une PR de validation distincte, sans modification de la logique de production. La branche distante est conservée.

## 25. Limites du système

Un broker, réplication 1, absence de test de perte définitive du volume Kafka. Pas de TLS/SASL sur ce service de test limité à loopback. DLQ mono-écrivain, reprise au moins une fois, déduplication applicative non persistante. Les champs libres historiques restent ceux du contrat adopté. Le test Spark local ne valide pas tout le déploiement collectif. Les données de performance dépendent de la machine et de sa charge.

## 26. Travail restant pour la semaine 7

Valider le pipeline collectif avec le schéma réellement déployé du Membre 3; confirmer le fuseau des dates DataCo; dimensionner un cluster répliqué, les partitions et la rétention; décider d’un état de déduplication durable et d’une politique de réparation DLQ; refaire les charges sur un environnement dédié; préparer la soutenance avec les commandes fournies.

## 27. Conclusion

Cette livraison réutilise les acquis et fournit des contrôles reproductibles de livraison, qualité, performance et reprise. Les critères effectivement validés sont reliés aux preuves; les limites de déploiement collectif et de garanties de livraison restent clairement distinguées des résultats locaux.
