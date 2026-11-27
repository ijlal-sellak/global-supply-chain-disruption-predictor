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
