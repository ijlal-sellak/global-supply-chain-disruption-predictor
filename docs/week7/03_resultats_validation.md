# Résultats réels de validation — semaine 7

Exécution du 4 décembre 2026, nouveau clone, branche `integration/week7-final`.

| Vérification | Résultat réel | Preuve |
|---|---|---|
| Contrat DataCo complet | 65 752 acceptés, 0 rejeté | evidence/05_data_and_branches.json |
| Régressions ingestion + contrat S7 | 106 tests PASS | evidence/32_final_unit_regression.txt |
| Tests ML historiques | 20 tests PASS | evidence/34_historical_ml_tests.txt |
| Kafka, tests indépendants | 10/10, 100/100, 1 000/1 000 ; lag final 0 | evidence/transport_*.json |
| Pipelines LR, RF, GBT | Entraînés, sauvegardés et rechargés | evidence/25_train_full.txt |
| Évaluation croisée Membre 4 | Métriques et confusion identiques, tolérance 1e-10 | evidence/29_member4_crosscheck.json |
| Flux complet | 1 110 commandes distinctes, 1 110 prédictions | evidence/week7-final-20261204/final_acceptance.json |
| Reprise Spark sans données | Résultats inchangés | même preuve finale |
| Identité du checkpoint | Même query_id sur 5 exécutions, 1 122 entrées | evidence/week7-final-20261204/checkpoint_verification.json |
| Doublons injectés | 10 isolés, aucune prédiction supplémentaire | evidence/week7-final-20261204/batch_3.json |
| Messages invalides injectés | 2 rejetés | même micro-batch |
| HDFS réel | 1 122 messages bronze, 1 110 commandes silver, 12 rejets | evidence/week7-final-20261204/hdfs_sql.json |
| Provenance SQL | IDs HDFS identiques au registre ; coordonnées Kafka uniques | même preuve HDFS |
| Arrêt et redémarrage de la pile | Offsets, fichiers HDFS et données PostgreSQL identiques | evidence/persistence_before.json et persistence_after.json |
| Dashboard | API reliée à PostgreSQL, total 1 110 | preuve finale, champ dashboard |

## Modèle retenu et interprétation

La sélection retient Random Forest sur validation. Répartition : 46 065 / 9 866 /
9 821 commandes pour train / validation / test. Sur le test séparé : accuracy
0,68771 ; précision retard 0,79375 ; rappel retard 0,58370 ; F1 retard 0,67271 ;
ROC-AUC 0,72585 ; PR-AUC 0,79592. Confusion : TN 3 602, FP 819, FN 2 248, TP 3 152.

Les prédictions du replay servent à vérifier l'intégration, pas à mesurer la
généralisation : ces commandes peuvent recouper l'entraînement. Les modèles
historiques sont conservés. Les trois nouveaux pipelines complets sont archivés
avec leur SHA-256 dans `artifacts/week7/` (archive de 125 869 octets).

## Incidents réellement rencontrés

- Dépendances Python incompatibles ou absentes : image complétée et contrôle
  d'import direct passé avant utilisation.
- Construction simultanée de la même image : une seule définition de build Spark.
- Connexions interrompues vers Docker Hub / PyPI : tentatives conservées, cache
  réutilisé et délai de téléchargement adapté.
- Le superviseur de construction a expiré avant Docker ; la création effective
  de l'image a été vérifiée séparément, sans assimiler le code 124 à un succès.
- Métadonnées Kafka temporairement indisponibles à la création du topic :
  récupération explicite côté consommateur, puis reprise du même test.
- Encodage Windows : documents français remis en UTF-8. Les éventuelles
  normalisations de blancs finaux des captures console ne modifient pas les
  valeurs ni les codes de retour.

Les essais échoués restent dans `evidence/` ; ils ne sont pas supprimés du bilan.

## Limites restant applicables

Un seul broker et un seul DataNode, réplication 1, ports locaux, absence de
validation de haute disponibilité. Le registre et les fichiers HDFS ne forment
pas une transaction distribuée : les analyses lisent les seuls batches validés.
Les écritures sont coordonnées par le driver et bornées à 1 000 événements.

Une nouvelle version du modèle ne rescore pas automatiquement les IDs déjà
présents : un backfill explicite serait nécessaire. Le découpage ML est par hash,
non chronologique ; le traitement historique des cibles manquantes est conservé.
Aucun algorithme de régression continue ou de clustering n'a été trouvé dans les
scripts ML, batch, Spark et streaming inspectés ; aucun résultat n'est inventé.

L'erreur héritée de `docker system df` liée à un snapshot manquant n'a pas été
corrigée par une purge, afin de préserver les autres projets. Elle n'a pas empêché
la validation de cette pile isolée. La mission fournie s'arrête au milieu de la
phase 6 : les exigences absentes ne sont pas certifiées par ce rapport.

## Captures des interfaces

Les captures du 4 décembre montrent les interfaces réelles après redémarrage.
Edge avait rendu la main avant la création des fichiers : le premier manifeste
indiquait donc à tort leur absence. Il est conservé avec une vérification séparée
des fichiers et de leurs empreintes. Le script attend désormais une sortie
complète et stable ; une capture absente provoque un échec explicite.
