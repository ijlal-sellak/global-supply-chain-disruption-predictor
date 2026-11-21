# Preuves semaine 5 — Membre 2

Les PNG sont des captures Edge des documents HTML affichant les sorties réelles.
Chaque fichier JSON conserve la commande, son code de sortie, stdout, stderr et
l'heure de capture. Les captures ne prétendent pas représenter le bureau ou le
terminal d'origine. Les exemples métier sont synthétiques, sauf l'audit du CSV
préparé antérieur qui ne publie que des agrégats et empreintes.

| Étape | Capture | Preuve structurée |
| --- | --- | --- |
| Branche autorisée | [01](01_branch.png) | [JSON](01_branch.json) |
| Provenance semaine 4 | [02](02_source.png) | [JSON](02_source.json) |
| Docker indisponible | [03](03_docker.png) | [JSON](03_docker.json) |
| 100 événements acceptés | [04](04_validation_valid.png) | [JSON](04_validation_valid.json) |
| 6 événements rejetés | [05](05_validation_invalid.png) | [JSON](05_validation_invalid.json) |
| Doublons et conflits | [06](06_duplicates.png) | [JSON](06_duplicates.json) |
| Audit historique et types Spark | [07](07_previous_data_and_spark.png) | [JSON](source_audit.json) |
| 67 tests PASS | [08](08_pytest.png) | [JSON](08_pytest.json) |
| Dry-run 100 événements | [09](09_dry_run.png) | [Statistiques](dry_run_stats.json) |
| Kafka test inaccessible | [10](10_kafka.png) | [JSON](kafka_result.json) |
| Kafka équipe inaccessible | [11](11_kafka_team.png) | [JSON](kafka_team_result.json) |
| Périmètre, secrets, fichiers préservés | [12](12_final_review.png) | [JSON](12_final_review.json) |
| Commit d'implémentation | [13](13_commit.png) | [JSON](13_commit.json) |
| Push de l'implémentation | [14](14_push.png) | [JSON](14_push.json) |
| Nouvelle tentative Docker | [15](15_docker_retry.png) | [JSON](15_docker_retry.json) |
| Contextes Docker | [16](16_docker_contexts.png) | [JSON](16_docker_contexts.json) |
| Docker Desktop en marche | [17](17_desktop_status.png) | [JSON](17_desktop_status.json) |
| État WSL | [18](18_wsl_status.png) | [JSON](18_wsl_status.json) |
| Conteneurs via desktop-linux | [19](19_docker_linux.png) | [JSON](19_docker_linux.json) |
| Processus moteur Linux | [20](20_wsl_engine.png) | [JSON](20_wsl_engine.json) |
| Démarrage du seul broker de test | [21](21_start_test_broker.png) | [JSON](21_start_test_broker.json) |
| Broker healthy | [22](22_test_broker_health.png) | [JSON](22_test_broker_health.json) |
| Publication et consommation réelles PASS | [23](23_kafka_real_integration.png) | [JSON](23_kafka_real_integration.json) |
| Résultat Kafka détaillé | [24](24_kafka_result.png) | [Résultat](kafka_real_result.json) |

Les codes 1 des étapes 05 et 06 sont attendus : le validateur signale la présence
de rejets. Les codes 1 des étapes 10 et 11 indiquent un blocage réel de connexion,
pas un succès d'intégration. L'étape 03 a expiré après 20 secondes.

Le blocage initial est désormais levé : les étapes 21 à 24 prouvent un vrai
aller-retour Kafka avec 100 messages, sans perte ni doublon. Le broker isolé
existant a été démarré sans redémarrer les autres services. Les traces WSL de
l'étape 18 conservent l'encodage UTF-16 original affiché par le wrapper UTF-8 ;
elles indiquent docker-desktop Running et Ubuntu Stopped.
