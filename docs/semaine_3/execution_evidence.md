# Journal d'exécution — Aya SDOUR

## État initial vérifié le 7 novembre 2026

Commandes exécutées : `git status`, `git remote -v`, `git branch -a`, `git log --oneline -10`, `git ls-files`, puis `git fetch origin`.

- Dépôt : `https://github.com/ijlal-sellak/global-supply-chain-disruption-predictor.git`.
- Branche existante : `feature/s3-ml-training` ; arbre propre au démarrage.
- Base intégrée : `2fc3c05` (merge du feature engineering), identique à `origin/main` lors de l'inspection.
- Aucun changement préalable à préserver, aucune fusion ni réinitialisation effectuée.
- Git : 2.47.1.windows.2. GitHub CLI (`gh`) absent du PATH.

## Diagnostic de l'environnement et tentatives

Le runner PowerShell isolé a échoué avant le lancement : erreur Windows 740, « l'opération demandée nécessite une élévation ». Les commandes suivantes ont utilisé l'élévation autorisée, sans modifier la configuration globale de la machine.

`docker pull apache/spark:4.0.1` a démarré mais le transfert était extrêmement lent. Le téléchargement redondant a été arrêté. Une tentative `pip download --no-deps pyspark==4.0.1 -d tmp/ml-downloads` a également été arrêtée, sans installation système.

Une image pédagogique déjà présente contient Spark 3.5.0, Java 8 et Python 3.10.12, mais pas NumPy. Sa construction isolée avec les dépendances ML a d'abord échoué : `ReadTimeoutError` sur `files.pythonhosted.org`, à 9,5/18,2 Mo de NumPy. Un nouvel essai a augmenté le timeout à 120 secondes. Ces essais ne sont pas des preuves d'entraînement.

L'installation locale `C:\spark\RELEASE` annonce **Spark 4.3.0**, identique aux métadonnées des Parquet. Python 3.11.9 possède déjà NumPy 1.24.3, Matplotlib 3.7.2, pytest 8.3.4 et ReportLab 4.4.3. Java 17 est disponible sous `C:\Program Files\Java\jdk-17`.

Le premier smoke test natif a démarré Spark et calculé `spark.range(10).count()`, puis échoué à la lecture des Parquet :

```text
java.lang.UnsatisfiedLinkError:
'boolean org.apache.hadoop.io.nativeio.NativeIO$Windows.access0(java.lang.String, int)'
```

`HADOOP_HOME` pointe vers une distribution incomplète, sans `bin/winutils.exe` ni bibliothèque native. Aucun binaire Windows non vérifié n'a été installé.

L'adaptateur Java `com.globalmentor:hadoop-bare-naked-local-fs:0.1.0` a été téléchargé depuis Maven Central dans `tmp/ml-jars/` (ignoré par Git). SHA-256 :

```text
e0cc30fb0531eb0b59468dc0abf5b257533d2365b5e9f45e795edd707aa78c62
```

Il est sélectionné uniquement pour le processus lancé par `ml/run_windows.ps1`. Le premier essai de classpath a échoué avec `ClassNotFoundException` ; le wrapper a été corrigé pour définir `SPARK_DIST_CLASSPATH` avant l'initialisation de Hadoop. Toutes les variables de processus sont restaurées à la sortie du wrapper. Référence : [documentation de l'adaptateur](https://github.com/globalmentor/hadoop-bare-naked-local-fs).

## Audit amont

Les neuf stages appris de `artifacts/processed/pipeline_features_model` n'ont pas de sous-dossier `data`. La commande suivante confirme que la règle partagée `data/` les ignore :

```powershell
git check-ignore artifacts/processed/pipeline_features_model/stages/00_Imputer_3f804b02e2ab/data/example.parquet
```

La distribution des catégories et les noms des 196 composantes sont néanmoins conservés dans les métadonnées des Parquet. Aucun prétraitement n'a été réentraîné et aucun artefact amont n'a été modifié.

## Vérifications réussies avant entraînement

```powershell
.\ml\run_windows.ps1 -Module ml.smoke
.\ml\run_windows.ps1 -Module pytest -ModuleArgs @('tests/test_ml.py','-q','--junitxml=ml/results/tests.xml')
```

Le smoke test complet a réussi sous Spark 4.3.0 / Python 3.11.9 / Java 17.0.12 : 52 452 commandes train, 13 300 test, 196 composantes, schémas identiques, aucun identifiant partagé, aucune valeur nulle, parité des vecteurs assemblés. Preuve : `ml/results/runtime_compatibility.json`.

Le premier lancement pytest a rencontré un plugin Web3 global incompatible (`ImportError: ContractName`). Le wrapper désactive l'autoload des plugins externes pour cette commande seulement. Le premier essai effectif a obtenu 17 succès et 3 erreurs de connexion des workers Python Windows lors de la construction de données synthétiques. Les fixtures ont été réécrites en Spark SQL pour reproduire le chemin JVM des données Parquet, sans affaiblir les cas invalides.

Le second essai complet a donné **20 passed, 1 warning in 135.46s**. L'avertissement est une dépréciation Jupyter sur les répertoires utilisateur ; aucun test n'est ignoré. Le test de persistance a réellement sauvegardé et rechargé un classifieur Spark, puis comparé ses prédictions. Preuve : `ml/results/tests.xml`.

La construction Docker de secours a finalement réussi après environ 26 minutes de transfert, mais n'a pas été utilisée pour l'expérience. Son Dockerfile exploratoire a été retiré des livrables afin de conserver une seule procédure reproduisant l'environnement réellement validé. Les téléchargements de roues NumPy redondants ont été arrêtés et n'ont pas été installés.

## Entraînement complet

```powershell
.\ml\run_windows.ps1 -Module ml.train_models *> ml\results\training.log
py -3.12 -m ml.audit_preprocessing
```

Le premier lancement avec redirection a traité un avertissement Java comme une erreur PowerShell ; aucun modèle n'avait été écrit. Le wrapper a été corrigé pour laisser le code de sortie natif déterminer le résultat, tout en conservant stderr. Le lancement suivant a terminé avec **code 0** et les trois modèles persistés.

Les trois candidats ont été comparés sur 10 377 commandes de validation réservées dans train. Random Forest a été choisi avant test (F1 validation 0,673902). Les trois modèles finaux ont ensuite été réajustés sur 52 452 commandes. Durées de `fit` : LR 2,687893 s ; RF 14,230412 s ; GBT 27,945453 s. Les temps de validation diffèrent et sont également conservés. Les sorties avant/après rechargement des trois modèles sont identiques sur vingt commandes chacun (`reload_checks.json`).

Le chargement réel du pipeline amont a échoué d'abord sur `org.apache.hadoop.fs.ChecksumException`. L'audit indépendant confirme onze métadonnées dont les CRC ne correspondent plus aux octets CRLF mais correspondent aux octets LF ; neuf dossiers appris restent absents. Aucun de ces fichiers amont n'a été modifié.

L'avertissement `dlopen(libopenblas.dll) failed` indique l'absence du BLAS natif ; Spark a poursuivi l'entraînement avec son chemin de repli. Des messages de nettoyage de processus Windows peuvent signaler un processus déjà terminé ; le code de sortie de l'expérience est 0 et les preuves de sauvegarde/rechargement ont été produites.

## Contrôles finaux des livrables

```powershell
.\ml\run_windows.ps1 -Module ml.predict
.\ml\run_windows.ps1 -Module ml.evaluate_models
.\ml\run_windows.ps1 -Module ml.visualize
.\ml\run_windows.ps1 -Module ml.build_report
py -3.12 -m compileall -q ml tests
git diff --exit-code -- README.md .gitignore artifacts ingestion spark streaming infra
```

Les quatre modules ont terminé avec code 0. Le smoke test séparé a chargé Random Forest et produit vingt sorties valides. La réévaluation des trois modèles enregistrés reproduit toutes les métriques initiales (tolérance 1e-12) ; les matrices couvrent chacune les 13 300 lignes du test. Preuve : `ml/results/final_verification.json`.

Neuf figures PNG ont été générées ; les graphiques de comparaison et d'importance RF ont été inspectés visuellement. Le PDF a été ouvert et analysé avec la bibliothèque locale pypdf : **11 pages, neuf images**, auteur, section finale et F1 mesuré présents. Preuve : `ml/results/pdf_verification.json`. Le rapport Markdown et le PDF sont générés à partir des mêmes résultats. La vérification du texte et de la structure PDF ne constitue pas une capture d'écran de chacune de ses pages.

Le contrôle Git des répertoires partagés a retourné 0 : aucun changement dans les fichiers de l'équipe. Les modèles locaux sont volontairement ignorés, ainsi que les logs et téléchargements temporaires. Les sommes SHA-256 et tailles des modèles sont livrées dans `model_manifest.json` pour permettre une copie complète contrôlée.
