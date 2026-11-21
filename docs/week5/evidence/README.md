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

Les codes 1 des étapes 05 et 06 sont attendus : le validateur signale la présence
de rejets. Les codes 1 des étapes 10 et 11 indiquent un blocage réel de connexion,
pas un succès d'intégration. L'étape 03 a expiré après 20 secondes.
