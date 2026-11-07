# Global Supply Chain Disruption Predictor — Week 3: Spark ML Training and Model Evaluation

**Aya SDOUR — Member 3 — Machine Learning**

École des Sciences de l'Information, Rabat — Big Data Plateformes & Big Data Analytics

Encadrante : Pr. El Ghali Btihal — Année universitaire 2026–2027

Exécution UTC : 2026-11-07T11:22:34.647941+00:00

Branche : `feature/s3-ml-training`

## 1. Contexte et objectifs

Cette contribution entraîne et compare trois classifieurs Spark pour anticiper le retard d'une commande DataCo. Le dépôt porte le nom « Supply Chain Disruption Predictor », mais les données disponibles décrivent des commandes et des résultats historiques de livraison. Elles ne permettent pas de mesurer des perturbations portuaires réelles. L'objectif opérationnel est donc une alerte de retard, fondée sur les informations planifiées à la création de commande.

## 2. Rôle et périmètre du membre 3

J'ai réalisé la validation des données préparées, l'entraînement MLlib, la comparaison des résultats, la sélection sur validation, la persistance des modèles, les tests et le contrat d'inférence. Cette affectation semaine 3 est celle de la consigne individuelle ; le README historique décrit d'autres affectations et n'a pas été réécrit. Aucun code de traitement ou d'ingestion d'un autre membre n'a été modifié. Les fichiers Parquet et le pipeline amont sont conservés intégralement.

## 3. Architecture globale

```text
DataCo / CSV → producteur Python → Kafka → Spark Structured Streaming
                                         ↓
                                  nettoyage / HDFS
                                         ↓
                  train/test préparés → Spark ML → modèles persistés
                                                       ↓
                         événements + prétraitement → prédictions → PostgreSQL → dashboard
```

Le travail exécuté ici couvre la branche batch d'entraînement et le rechargement pour inférence sur Parquet. L'intégration Kafka/PostgreSQL/dashboard est une étape suivante ; elle n'est pas présentée comme déployée.

## 4. Dépendances envers les membres 1 et 2

Le nettoyage amont vérifie les identifiants, les doublons et la cible, puis fournit `events_cleaned`. L'ingestion normalise les noms DataCo, conserve une ligne par commande et rejoue les événements historiques dans Kafka. `spark/jobs/02_features.py` répartit les identifiants de commandes, ajuste le prétraitement sur train et fournit les vecteurs consommés ici. Les sources étudiées sont `docs/member1_data_quality_spark.md`, `docs/data_contract_member2.md` et `docs/schema_contract_s3.md`.

Une anomalie de livraison des artefacts a été identifiée : les neuf stages appris du pipeline ne contiennent pas leurs dossiers `data/`. La règle Git racine `data/` ignore aussi ces sous-dossiers. La tentative réelle de `PipelineModel.load` échoue ; l'erreur est conservée dans `ml/results/pipeline_audit.json`. Le prétraitement n'a pas été réajusté pour masquer ce problème.

L'erreur immédiate est un checksum invalide sur les métadonnées : `core.autocrlf=true` a converti les fins de ligne en CRLF sans recalculer les `.crc`. L'audit en lecture seule `preprocessing_integrity.json` vérifie les onze fichiers de métadonnées et confirme que leurs CRC correspondent aux octets LF. Aucun fichier n'a été normalisé sur place. Il faut récupérer une archive binaire complète du pipeline original ; corriger seulement les fins de ligne ne restituerait pas les paramètres appris manquants.

## 5. Dataset et contrat de données

| Partition originale | Lignes | Commandes distinctes | Classe 0 | Classe 1 |
|---|---:|---:|---:|---:|
| Train | 52452 | 52452 | 23692 | 28760 |
| Test | 13300 | 13300 | 6012 | 7288 |

Ces nombres proviennent de lectures `spark.read.parquet` et d'agrégations Spark, non d'une reprise des chiffres du rapport amont. Les chemins sont `artifacts/processed/train/` et `artifacts/processed/test/`. La cible numérique `late_delivery_risk` est conservée telle que fournie : 1 pour le retard historique, 0 sinon. Elle n'est jamais recalculée depuis `delay_days`.

Le vecteur `features` est un `VectorUDT` de 196 composantes. Le schéma complet est exporté dans `ml/results/input_schema.json` ; son empreinte SHA-256 pour train est `bd16a33c77d00047d2c182828add0e95ef00d7889242a6983bb4d0c45dbfe77a`. Les schémas train/test sont identiques. Les contrôles de labels, vecteurs, dimensions et valeurs non finies ont abouti sans anomalie. Les comptes de valeurs nulles par colonne sont dans `data_validation.json`.

![Distribution des classes](../../ml/results/figures/class_distribution.png)

Figure 1 — Distribution observée, sans rééquilibrage ni rééchantillonnage du test.

## 6. Features et prévention de la fuite

Les entrées réelles sont `scheduled_shipping_days`, `shipping_mode`, `destination_country`, `destination_region`, `market`. `order_item_quantity`, cité comme possibilité dans le script amont, n'est pas disponible et ne figure pas dans le vecteur. L'imputation moyenne produit une composante numérique ; quatre indexeurs et encodeurs one-hot produisent les autres composantes. Les noms sont issus des métadonnées Spark, jamais inventés.

L'instant visé est la création de commande : délai contractuel, niveau de service et destination sont supposés disponibles. Il reste à confirmer en production que ces champs n'ont pas été révisés après coup. `delivery_status`, `actual_shipping_days`, `delay_days`, `delay_hours`, les horodatages de livraison et la cible sont exclus du vecteur. `order_id` sert au contrôle des partitions, pas à la prédiction.

Commandes partagées train/test : **0**. Le split amont est aléatoire groupé par identifiant, graine 42, et non chronologique. Aucun nouveau split train/test n'a été créé. Une validation temporelle ultérieure sera nécessaire pour apprécier la généralisation à de nouvelles périodes.

## 7. Environnement exécuté

| Composant | Version |
|---|---|
| Spark / PySpark | 4.3.0 |
| Python | 3.11.9 |
| Java | 17.0.12 |
| NumPy | 1.24.3 |
| Matplotlib | 3.7.2 |
| pytest | 8.3.4 |
| ReportLab | 4.4.3 |

L'exécution utilise Windows natif depuis PowerShell, deux threads Spark locaux, 2 Gio de mémoire pilote, quatre partitions shuffle et le fuseau de session UTC. Ce réglage ne prouve pas le fuseau des horodatages historiques. Le smoke test `spark.range(10).count() == 10` a réussi avant l'entraînement. Le wrapper `ml/run_windows.ps1` réutilise Spark déjà installé et configure uniquement son processus. Le système de fichiers local est `com.globalmentor.apache.hadoop.fs.BareLocalFileSystem`.

Les métadonnées Parquet et pipeline amont annoncent Spark 4.3.0, contre 4.0.1 dans la documentation de nettoyage et 3.5 dans Compose. Le runtime exécuté correspond exactement aux métadonnées amont. Les modèles finaux sont sauvegardés/rechargés dans cette même version ; leur compatibilité avec le streaming Compose 3.5 n'est pas acquise.

## 8. Régression logistique

Ce modèle estime une probabilité via une fonction logistique d'une combinaison linéaire des composantes. Paramètres : `maxIter=100`, régularisation L2 `regParam=0.01`, `elasticNetParam=0`, `tol=1e-6`, standardisation Spark par défaut. C'est une référence simple et régularisée pour les nombreuses variables indicatrices ; elle ne modélise pas directement les interactions non linéaires.

## 9. Random Forest

La forêt agrège 80 arbres, profondeur maximale 6, `maxBins=32`, graine 42. Elle permet des interactions entre niveau de service, délai contractuel et destinations, tout en limitant la profondeur. L'importance exportée mesure la réduction d'impureté ; elle n'est ni causale ni une preuve d'effet métier et peut être biaisée par les catégories.

## 10. Gradient-Boosted Trees

Le GBT ajoute séquentiellement 40 arbres, profondeur 4, pas `stepSize=0.1`, `maxBins=32`, graine 42. Il corrige progressivement les erreurs de classement, au prix d'un ajustement séquentiel et d'une complexité supérieure. Le classifieur est le `GBTClassifier` de PySpark, sans substitution par une bibliothèque locale.

## 11. Protocole d'entraînement et de sélection

Le train original est réparti par hash d'identifiant : `pmod(xxhash64(cast(order_id as string), lit(42)), 5)`. Le groupe 0 devient validation ; les quatre autres deviennent ajustement des candidats. Cette règle conserve les commandes groupées et ne dépend pas de l'ordre des lignes. Effectifs : 42075 pour l'ajustement, 10377 pour la validation.

Les hyperparamètres sont fixés à l'avance. Les trois familles sont comparées sur cette seule validation ; le choix est enregistré avant de calculer les métriques test. Chaque modèle est ensuite réajusté sur tout le train original. Aucune recherche d'hyperparamètres ni optimisation de seuil sur test n'est effectuée. Une recherche plus large n'a pas été ajoutée à ces baselines.

Le prétraitement livré avait déjà été ajusté sur tout train. La validation a donc participé à l'estimation non supervisée des moyennes et vocabulaires amont ; cette réserve limite la pureté de la comparaison interne. Le test reste hors ajustement. Refaire le prétraitement aurait contredit l'objectif de consommer les vecteurs préparés et introduit un autre contrat de features.

| Candidat | F1 retard validation | Rappel validation | PR-AUC validation |
|---|---:|---:|---:|
| logistic_regression | 0.6640 | 0.5509 | 0.7973 |
| random_forest | 0.6739 | 0.5826 | 0.8000 |
| gbt | 0.6616 | 0.5412 | 0.8037 |


## 12. Métriques

Au seuil 0,5 : précision retard = TP/(TP+FP), rappel retard = TP/(TP+FN), F1 retard = 2TP/(2TP+FP+FN). Une division par zéro retourne 0 pour ces scores ; un ensemble vide est refusé. Accuracy = (TP+TN)/N. Le F1 pondéré moyenne les F1 des deux classes selon leur effectif et reste distinct du F1 positif.

ROC-AUC et PR-AUC sont calculées par `BinaryClassificationEvaluator` sur `rawPrediction`, avec `numBins=0` pour éviter le sous-échantillonnage des seuils. PR-AUC désigne l'aire Spark sous la courbe précision-rappel, et non une métrique renommée « average precision ». Les courbes sont construites à partir des probabilités réellement prédites, regroupées à score égal. Le temps chronométré couvre seulement `fit`.

## 13. Résultats réels sur test

| Modèle | Accuracy | Précision retard | Rappel retard | F1 retard | F1 pondéré | ROC-AUC | PR-AUC | Temps (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| logistic_regression | 0.6910 | 0.8355 | 0.5429 | 0.6582 | 0.6852 | 0.7241 | 0.7934 | 2.6879 |
| random_forest | 0.6865 | 0.7908 | 0.5819 | 0.6705 | 0.6843 | 0.7272 | 0.7956 | 14.2304 |
| gbt | 0.6920 | 0.8426 | 0.5384 | 0.6570 | 0.6857 | 0.7257 | 0.7970 | 27.9455 |


Les résultats complets, sans arrondi de présentation, sont dans `ml/results/model_comparison.csv` et `.json`. Les paramètres effectifs, chemins, empreintes des sources et comptes sont dans `experiment_metadata.json`.

![Comparaison](../../ml/results/figures/model_comparison.png)

Figure 2 — Comparaison descriptive sur le test indépendant ; ce graphique n'a pas servi à régler les modèles.

## 14. Matrices de confusion

| Modèle | TN | FP | FN | TP |
|---|---:|---:|---:|---:|
| logistic_regression | 5233 | 779 | 3331 | 3957 |
| random_forest | 4890 | 1122 | 3047 | 4241 |
| gbt | 5279 | 733 | 3364 | 3924 |


![Matrice LR](../../ml/results/figures/confusion_logistic_regression.png)

![Matrice RF](../../ml/results/figures/confusion_random_forest.png)

![Matrice GBT](../../ml/results/figures/confusion_gbt.png)

Figures 3 à 5 — Lignes : classes réelles ; colonnes : classes prédites. La classe 1 est le retard.

## 15. Analyse comparative et modèle retenu

Le modèle retenu sur validation est **random_forest**. La règle maximise le F1 retard, puis le rappel, puis la PR-AUC en cas d'égalité. Un candidat doit conserver des vrais négatifs et dépasser la précision de la stratégie « toujours retard ». Cette règle équilibre la détection et la charge d'alertes sans inventer un coût financier des erreurs.

Sur test, le modèle choisi détecte 4241 retards et en manque 3047, avec 1122 fausses alertes et 4890 vrais négatifs. Son rappel vaut 58.19% et sa précision 79.08%. La stratégie toujours positive aurait un rappel de 100 %, une précision de 54.80% et un F1 de 0.7080. Les résultats ne justifient donc pas de confondre rappel élevé et utilité opérationnelle.

Le F1 du modèle choisi est inférieur à celui de cette référence toujours positive. Ce résultat est une limite explicite du seuil fixe : le choix conserve une précision supérieure et des vrais négatifs, plutôt que de déclencher une alerte pour chaque commande. Une étude ultérieure des seuils devra utiliser une validation dédiée.

![ROC](../../ml/results/figures/roc_curves.png)

![Précision-rappel](../../ml/results/figures/pr_curves.png)

Figures 6 et 7 — Courbes calculées sur les scores du test, avec références aléatoire et prévalence. Les écarts ponctuels entre modèles ne constituent pas une preuve de significativité statistique ; aucun intervalle de confiance n'a été calculé.

## 16. Interprétation des arbres

![Importance RF](../../ml/results/figures/importance_random_forest.png)

![Importance GBT](../../ml/results/figures/importance_gbt.png)

Figures 8 et 9 — Les douze composantes les plus importantes selon la réduction d'impureté. Les noms sont ceux du vecteur Spark original. Les indicatrices d'un même champ sont séparées ; il ne faut pas assimiler leur rang individuel à l'importance globale d'un pays ou à une causalité.

Les trois premières composantes mesurées de chaque modèle sont :

- random_forest : `scheduled_shipping_days_imputed` (0.323), `shipping_mode_vec_Standard Class` (0.267), `shipping_mode_vec_First Class` (0.195)
- gbt : `scheduled_shipping_days_imputed` (0.587), `shipping_mode_vec_First Class` (0.325), `shipping_mode_vec_Second Class` (0.016)

## 17. Sauvegarde et rechargement

Les trois modèles sont enregistrés dans `ml/models/`, dans des sous-dossiers distincts. Taille locale totale : 109,702 octets, fichiers techniques inclus. Ils sont exclus de Git par `ml/.gitignore` et remis via copie complète ou stockage d'artefacts approuvé. Le manifeste `model_manifest.json` permet de vérifier l'intégrité.

`LogisticRegressionModel.load`, `RandomForestClassificationModel.load` et `GBTClassificationModel.load` sont employés selon le type. Pour chaque modèle, vingt commandes de test donnent exactement les mêmes sorties avant et après rechargement ; preuves : `reload_checks.json`. Le smoke test séparé du modèle retenu a produit 20 lignes et le statut `passed`.

## 18. Préparation de l'intégration streaming

Le classifieur attend le vecteur existant, sans label obligatoire à l'inférence. `ml.predict.predict` conserve les identifiants disponibles et expose `prediction: int`, `probability_late: double`. Dans un futur `foreachBatch`, le modèle peut être chargé une fois côté pilote. Il faudra ajouter version du modèle, traçabilité et écriture idempotente dans le sink.

Pour des événements bruts, il faut d'abord récupérer le pipeline original complet, le charger dans un runtime compatible et vérifier la parité des vecteurs sur des commandes de référence. Aucun ordre catégoriel ne doit être réinventé. Le contrat détaillé figure dans `handoff_membre_4.md`. Le pipeline actuellement versionné est incomplet : l'inférence brute reste bloquée, même si l'inférence sur vecteurs a réussi.

## 19. Tests et preuves d'exécution

Résultat pytest : 20 cas, 0 échecs, 0 erreurs, 0 ignorés. Le fichier `ml/results/tests.xml` est la preuve automatisée. Les tests couvrent schéma, colonne absente, labels invalides, jeu vide, classe manquante, vecteurs nuls/non finis/incohérents, contamination d'identifiants, calcul des métriques, sélection non triviale, configuration reproductible, sauvegarde/rechargement et sortie d'inférence.

Les validations sur données réelles sont exportées séparément : démarrage Spark (`spark_smoke.json`), audit des partitions (`data_validation.json`), tentative de chargement du prétraitement (`pipeline_audit.json`), rechargement des trois modèles (`reload_checks.json`), inférence du modèle retenu (`inference_smoke.json`). Les commandes et contrôles Git sont consignés dans `execution_evidence.md`.

## 20. Difficultés, limites et solutions

Le lancement PowerShell isolé a initialement été refusé par Windows (erreur 740) ; l'exécution a nécessité l'autorisation d'élévation du runner. Les téléchargements Docker étaient trop lents et une installation de dépendances a subi un timeout. Le Spark 4.3.0 local a finalement été réutilisé. L'accès natif Hadoop échouait avec `NativeIO$Windows.access0` ; l'adaptateur Java GlobalMentor 0.1.0, téléchargé depuis Maven Central et vérifié par SHA-256, a permis l'accès aux fichiers sans installer de binaire natif ni modifier le système. Le wrapper restaure ses variables d'environnement à la sortie. Un plugin pytest Web3 global provoquait une erreur d'import ; son autoload est désactivé uniquement pour les tests de cette contribution. L'intégrité incomplète du pipeline amont interdit toujours une promesse d'inférence brute immédiate ; cette limite est livrée explicitement au membre 4.

La source traite une ligne par commande et ne représente pas toutes les lignes d'articles. Le script d'ingestion remplace les labels absents par 0 ; la source brute n'étant pas réauditée ici, la quantité initiale de ces imputations reste inconnue. Les commandes annulées peuvent figurer dans la classe 0 suivant la cible DataCo. Le split aléatoire ne mesure pas la dérive temporelle. Les probabilités ne sont pas calibrées et le coût métier des alertes n'est pas fourni. Les importances ne sont pas causales.

## 21. Conclusion et perspectives

La contribution fournit trois modèles Spark réellement entraînés, une sélection documentée avant test, des résultats traçables et une inférence vérifiée sur vecteurs préparés. La prochaine priorité est la remise du prétraitement original complet et la vérification du contrat streaming. Une validation temporelle, une calibration et un seuil décidé avec le métier pourront ensuite être étudiés sur des données dédiées, sans réutiliser le test actuel pour optimiser les choix.

## 22. Reproduction et remise

Les commandes PowerShell exactes figurent dans `ml/README.md`. Utiliser `ml/run_windows.ps1` pour exécuter successivement `ml.smoke`, pytest, `ml.train_models`, `ml.visualize`, `ml.predict`, `ml.evaluate_models` et `ml.build_report`. Un second entraînement exige de nouveaux chemins de sortie afin de préserver les artefacts précédents. Les versions et paramètres sont figés, mais l'identité bit à bit entre runtimes ou nombres de partitions différents n'est pas garantie.

À remettre : ce rapport Markdown et son PDF, les scripts/tests de la branche, les CSV/JSON et les neuf figures. Les modèles locaux accompagnent la remise selon le canal convenu avec l'équipe ; leur absence du dépôt est volontaire. Le hash du commit et le statut du push figurent dans le compte rendu de livraison, sans promettre un PR non créé.

Référence technique : [persistance et compatibilité des pipelines Spark](https://spark.apache.org/docs/4.0.1/ml-pipeline.html#backwards-compatibility-for-ml-persistence).
