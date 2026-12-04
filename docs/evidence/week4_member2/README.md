# Preuves semaine 4 — Aya Sdour, membre 2

Ces fichiers proviennent de l'exécution locale du 10 novembre 2026. Les exemples dans `ingestion/fixtures/` sont synthétiques et explicitement séparés des mesures sur le CSV DataCo réel.

| Preuve | Interprétation |
|---|---|
| `dataset_audit.json` | Effectifs, colonnes, distribution et SHA-256 du CSV préparé existant |
| `full_contract_validation.json` | Validation des 65 752 lignes, sans publication |
| `unit_tests.xml`, `unit_tests_output.txt` | 41 tests pytest sans broker |
| `dry_run.json`, `dry_run.jsonl` | 100 lignes réelles validées, aucune publication |
| `anomalies.json`, `anomalies_rejects.jsonl` | Fixture : 3 lignes acceptées, 1 rejet de date invalide |
| `rate_*.json`, `rate_*_consumer.json` | Confirmations, consommation et offsets pour 10/50/100 événements/s |
| `performance.json` | Mesures de la dernière suite complète, sans sélection du meilleur essai |
| `unavailable*` | Échec de livraison attendu quand le broker est absent |
| `recovery*` | Publication pendant indisponibilité puis récupération du broker dédié |
| `interrupted*`, `restarted*`, `restart_consumer.json` | Arrêt contrôlé, relance et doublons observés |
| `spark_contract.json` | Parsing Spark réel avec schéma et transformations d'équipe inchangés |
| `integration_results.json`, `integration_exit_code.txt` | Résumé de la suite et code de sortie réel du processus Python |
| `integration_commands.json` | Arguments exacts des sous-processus de publication |
| `environment.json`, `docker_image.txt` | Versions et digest de l'image exécutée |

Les `.jsonl` contiennent uniquement les logs applicatifs JSON. Les `*_stderr.txt` conservent séparément les diagnostics Kafka ; certains sont vides quand aucune erreur n'est émise. Les erreurs de connexion des scénarios de panne sont attendues. Les numéros de lignes et règles de rejet ne révèlent pas les valeurs rejetées.

La première tentative Kafka a échoué sur la résolution IPv6 de localhost : le Compose dédié annonce désormais 127.0.0.1. Une redirection PowerShell de stderr a ensuite rendu le code du shell ambigu ; la dernière suite a été capturée par subprocess Python et s'est terminée avec le code 0. Le champ de version confluent-kafka est relevé via importlib.metadata pour éviter de tronquer le retour chaîne de version() de ce client. Aucune métrique n'est reconstruite depuis un résultat attendu.

Commandes d'exécution : voir `ingestion/WEEK4.md`. Pour préserver cette exécution lors d'un nouvel essai, utiliser `python -m ingestion.integration_check --output tmp/member2/new-run`. La commande `python -m ingestion.build_week4_report` régénère le rapport à partir des preuves canoniques et refuse les résultats incohérents ou incomplets. Il n'y a pas de capture d'écran fabriquée.
