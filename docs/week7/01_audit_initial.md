# Audit initial — intégration finale, semaine 7

Date : 4 décembre 2026. Nouveau clone : `C:/Users/sdour/Documents/global-supply-chain-week7-final`.
Branche : `integration/week7-final`. Aucun ancien dossier local modifié.

## Sources et historique

Le fork `origin` (ay0788) était à `a9bad48`. Le dépôt collectif `team`
(ijlal-sellak) est à `9f7fefc` ; ses modifications ont été fusionnées dans
la branche d'intégration en préservant les commits des quatre membres.
Aucune branche distante `integration/week7-final` n'existait au démarrage.

Toutes les branches collectives sont ancêtres de team/main sauf :
- `feature/member4-week6` : commit `c52cd66`, évaluation ML et rapport utiles.
  La PR fusionnée `13d80c7` n'ajoutait qu'un journal Git dans un fichier nommé `ks…`.
  Reprise sélective de `spark/jobs/04_evaluate.py` et du rapport Membre 4.
  Le Compose de cette branche est antérieur à la configuration Membre 1 et
  contient des identifiants de démonstration ; il n'est pas réintroduit.
  Les entrées synthétiques, sorties Parquet et dump SQL ne sont pas nécessaires
  pour le test sur le vrai DataCo ; ils restent disponibles dans la branche source.
- `feature/week4-member2-kafka-ingestion` : seul un ancien merge supplémentaire,
  fonctionnalités déjà présentes ; pas de reprise de code ancien.
- `feature/week4-streaming-inference` : deux commits documentaires ; le rapport
  est déjà représenté sous un nom variant par la casse. Ne pas créer une
  collision de chemins sur Windows.

## État au début de cette mission

Les réussites des semaines précédentes sont des références historiques,
pas des validations de ce nouveau clone. La colonne État ci-dessous reflète
l'audit initial, avant les nouvelles expériences.

| Composant | Travail existant | Branche source | État | Problème | Action nécessaire |
|---|---|---|---|---|---|
| Infrastructure | Compose, start/setup/monitor/smoke | member1-week6, team/main | Implémenté mais non testé | Noms de conteneurs globaux, port 8080 occupé, image Spark locale absente | Isoler le projet, aligner images et ports, vérifier santé réelle |
| Ingestion | Contrat 16 champs, producteur, DLQ, tests | member2-week6 | Implémenté mais non testé | Ancien environnement hors clone ; topic du scoring divergent | Venv indépendant, revalidation puis 10/100/1000 événements réels |
| Données | CSV préparé DataCo versionné, Parquet historiques | complete-ingestion-datasets, team/main | Implémenté mais non testé | Préparation ancienne, granularité commande | Vérifier hash, cardinalité et règles sans remplacer les données |
| Kafka vers HDFS | readStream Kafka, clean_events, sink Parquet | spark-streaming | Partiellement implémenté | Rejets filtrés sans quarantaine, chemins codés en dur | Pipeline configurable, quarantaine, preuve des micro-batches et checkpoints |
| Scoring streaming | score_stream.py et foreachBatch | week5-spark-ml | Partiellement implémenté | Topic week5_test, modèles incomplets, append non idempotent, chemins simulés | Aligner contrat/topic, modèles complets et persistance idempotente |
| Spark vers PostgreSQL | staging + transaction ON CONFLICT | week5-dashboard | Partiellement implémenté | Table dataco_streaming_test attendue mais non créée par sql/init.sql | Réutiliser principe transactionnel et normaliser la destination |
| HDFS et Spark SQL | scripts Hadoop, batch/spark_sql_analysis.py | infrastructure, data-quality-pyspark | Implémenté mais non testé | Deux réplicas, environnement non démarré, exemples locaux historiques | Démontrer lecture HDFS de données réellement ingérées |
| ML | LR/RF/GBT, métriques et contrôles anti-fuite | s3-ml-training | Partiellement implémenté | ml/models absent ; pipelines versionnés sans data/ ; métadonnées Spark 4.3 face runtime 3.5 | Vérifier artefacts, compléter un nouveau pipeline cohérent si nécessaire, préserver résultats historiques |
| Évaluation M4 | 04_evaluate.py | member4-week6 | Non intégré | PR sans Compose n'a pas inclus le code ; label par défaut générique | Reprendre le script et tester sur prédictions réelles |
| PostgreSQL | sql/init.sql, vues, clé event_id/model_version | week5-dashboard | Implémenté mais non testé | Plusieurs schémas historiques divergents | Utiliser convention semaine 5 et tester UPSERT/reprise |
| Dashboard | Répertoire sans code applicatif versionné | team/main | Manquant | Aucun écran relié aux vues SQL | Compléter une interface sur les données réelles |
| Tests | 90 unitaires ingestion, Kafka opt-in, tests ML | plusieurs branches | Implémenté mais non testé | test_scoring_local exécute Spark à l'import | Tests ciblés puis validation collective documentée |

## Contraintes observées

- Windows, Git 2.47.1, Docker 28.3.2 / Compose 2.38.2 ; Python par défaut 3.11.9,
  Python 3.12 disponible via `py -3.12`.
- RAM physique totale ~15,7 Gio, libre initialement ~0,66 Gio ; environ 23 Gio libres sur C:.
- Port 8080 pris par Apache du service EDB PEM ; ne pas l'arrêter.
- Docker Desktop initialement arrêté, puis démarré. Les conteneurs des autres
  projets ne sont ni arrêtés ni supprimés.
- `docker system df` échoue sur un snapshot manquant hérité. Aucune purge ni
  suppression de volume n'est effectuée pour masquer ce problème.
- La mission reçue est tronquée au milieu de la phase 6 ; suite demandée à
  l'utilisateur. Les phases complètes et l'architecture explicite restent le cadre.

## Choix de correction à vérifier

Réutiliser le contrat et clean_events, sql/init.sql et les métriques ML.
Créer une configuration finale isolée plutôt que remplacer le Compose historique.
Conserver les modèles historiques et leurs résultats ; un nouveau prétraitement
ne doit jamais être associé silencieusement aux anciens classifieurs.
La validation des écritures foreachBatch doit gérer leur garantie au moins une fois.

Références officielles :
- https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html
- https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html
