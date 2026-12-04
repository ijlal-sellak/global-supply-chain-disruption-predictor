# Semaine 3 — Aya SDOUR, membre 3 (Machine Learning)

Trois classifieurs **PySpark ML** consomment les Parquet existants sans réentraîner le prétraitement : régression logistique, Random Forest et GBT. Les scripts se lancent à la racine du dépôt. Aucun fichier d'un autre membre n'est modifié.

## Environnement et exécution sous PowerShell

L'expérience utilise **Windows natif, Spark/PySpark 4.3.0, Java 17.0.12 et Python 3.11.9**, déjà installés. Le runtime Spark correspond exactement à celui des Parquet. NumPy, Matplotlib, pytest et ReportLab existants sont réutilisés ; versions dans `requirements.txt` et `results/environment.json`. Aucune configuration système n'est modifiée.

`run_windows.ps1` configure le processus, puis restaure son environnement. Ses paramètres `-SparkHome`, `-JavaHome` et `-Python` permettent de changer les installations utilisées (valeurs par défaut : `C:\spark`, `C:\Program Files\Java\jdk-17`, `python`). L'adaptateur Java de système de fichiers est téléchargé depuis Maven Central dans `tmp/ml-jars/`, puis vérifié par SHA-256. Il remplace l'accès natif Hadoop absent de la machine, sans installer de `winutils.exe`.

```powershell
.\ml\run_windows.ps1 -Module ml.smoke
.\ml\run_windows.ps1 -Module pytest -ModuleArgs @('tests/test_ml.py','-q','--junitxml=ml/results/tests.xml')
.\ml\run_windows.ps1 -Module ml.train_models
.\ml\run_windows.ps1 -Module ml.visualize
.\ml\run_windows.ps1 -Module ml.predict
.\ml\run_windows.ps1 -Module ml.evaluate_models
.\ml\run_windows.ps1 -Module ml.build_report
```

Le premier entraînement refuse d'écraser un dossier de modèles ou une comparaison existante. Pour une nouvelle exécution, ajouter `-ModuleArgs @('--models','ml/models/run2','--results','ml/results/run2')` à la commande d'entraînement, puis transmettre ces chemins aux commandes d'inférence, d'évaluation et de visualisation. Le rapport académique décrit l'exécution canonique `ml/results`.

Sur une autre machine, installer une distribution Spark 4.3.0 et Java 17, puis créer un environnement Python 3.11 isolé : `py -3.11 -m venv .venv` et `.\.venv\Scripts\python.exe -m pip install -r ml/requirements.txt`. Passer ensuite `-Python .\.venv\Scripts\python.exe` au wrapper, avec les chemins Spark/Java appropriés. La machine de cette expérience possédait déjà ces bibliothèques : elles n'ont pas été réinstallées. Les tentatives Docker abandonnées et leurs erreurs de transfert sont consignées dans le journal d'exécution.

## Contrat et méthode

- Entrées : `artifacts/processed/train`, `artifacts/processed/test` ; label numérique `late_delivery_risk`, positif = retard historique.
- `features` : `VectorUDT`, 196 composantes, ordre exact décrit dans `results/data_validation.json` et métadonnées dans `results/input_schema.json`.
- Une partition de validation est réservée **dans train**, par `pmod(xxhash64(cast(order_id as string), lit(42)), 5) == 0`. Les autres commandes servent à ajuster les trois candidats. Le split train/test d'origine est conservé.
- Choix avant toute évaluation test : F1 de la classe retard maximal ; égalités départagées par rappel, PR-AUC puis nom. Exiger TN > 0 et précision supérieure à la prévalence interdit le choix trivial « toujours en retard ».
- Le prétraitement préexistant a vu tout train, y compris cette validation : la comparaison interne n'est donc pas strictement indépendante du prétraitement non supervisé. Le test reste exclu de tout ajustement.
- Paramètres fixés dans `config.py`, graines 42 pour les arbres ; aucun réglage de seuil ou hyperparamètre sur test. Les trois modèles finaux sont réajustés sur tout train.
- Seuil 0,5 ; précision, rappel et F1 **positifs**, F1 pondéré séparé, ROC-AUC et PR-AUC Spark sans approximation par bins (`numBins=0`). Temps = ajustement seul, hors évaluation/sauvegarde.

## Modules et sorties

`data_validation.py` refuse labels invalides, absence de classes, vecteurs vides/non finis, métadonnées incohérentes et commandes partagées. `train_models.py` enregistre les trois modèles, compare leurs prédictions avant/après rechargement et exporte les résultats. `evaluate_models.py` réévalue les modèles enregistrés ; `predict.py` teste l'inférence du modèle choisi. `visualize.py` produit neuf figures à partir des résultats réels. `build_report.py` crée le rapport français et son PDF.

Les modèles Spark sont dans `ml/models/{logistic_regression,random_forest,gbt}` et sont exclus de Git. Les résultats JSON/CSV, figures et rapports sont versionnés. Ne pas supprimer les sous-dossiers `data` des modèles lors du transfert : ils contiennent les paramètres appris. Pour un transfert local, copier tout `ml/models` et vérifier `results/model_manifest.json` ; pour un transfert distant, utiliser un stockage d'artefacts approuvé par l'équipe.

## Limite d'intégration identifiée

Le pipeline amont annonce Spark **4.3.0**, mais ses neuf stages appris n'ont pas de dossiers `data/` dans le dépôt (la règle racine `data/` les ignore). Les métadonnées seules ne constituent pas un modèle chargeable. L'expérience tente réellement `PipelineModel.load` et conserve l'erreur dans `results/pipeline_audit.json`. Les vecteurs préparés peuvent être utilisés sans ce modèle ; les événements bruts nécessitent sa copie complète originale et une vérification de compatibilité. **Ne pas recréer les index de catégories ni réentraîner un encodeur pour servir ces classifieurs.**

L'erreur immédiate de chargement est un checksum invalide sur les métadonnées : `core.autocrlf=true` a converti les fins de ligne en CRLF, tandis que les fichiers `.crc` correspondent aux octets LF. L'audit `python -m ml.audit_preprocessing` vérifie les CRC sans modifier de fichier ; les résultats sont dans `results/preprocessing_integrity.json`. Une archive binaire complète de l'original résout la conservation des octets et des dossiers appris. Restaurer uniquement les fins de ligne ne restitue pas les paramètres manquants.

La compatibilité des modèles persistés concerne principalement leur chargement dans une version ultérieure ; charger un modèle 4.3 avec 3.5 n'est pas garanti ([documentation Spark](https://spark.apache.org/docs/4.0.1/ml-pipeline.html#backwards-compatibility-for-ml-persistence)). Les classifieurs de cette contribution sont sauvegardés et rechargés avec Spark 4.3.0. Le runtime streaming Compose 3.5 doit être aligné et testé avant déploiement.

Adaptateur local : [GlobalMentor Hadoop Bare Naked Local FS](https://github.com/globalmentor/hadoop-bare-naked-local-fs), version 0.1.0, licence Apache-2.0, SHA-256 `e0cc30fb0531eb0b59468dc0abf5b257533d2365b5e9f45e795edd707aa78c62`. Son utilisation est limitée au travail local ; le déploiement Linux n'en a pas besoin. Les avertissements de détection native Hadoop peuvent subsister au démarrage ; les opérations de lecture, sauvegarde et rechargement font l'objet de tests réels.

Voir le [contrat de passage au membre 4](../docs/semaine_3/handoff_membre_4.md), le [rapport français](../docs/semaine_3/rapport_membre_3_aya_sdour.md) et les preuves dans `ml/results/`.
