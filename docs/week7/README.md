# Semaine 7 — intégration finale

Contribution ingestion et intégration : **aya — Membre 2**, en réutilisant les
composants et contributions des autres membres décrits dans l’audit.

Travail sur `integration/week7-final`, dans un nouveau clone. La branche locale
`main` et les anciens dossiers de travail sont conservés.

## Livrables

- [Démonstration d’aya : 10 nouvelles commandes et résultats à 1 120 prédictions](05_demonstration_aya.md)
- [Nouveau frontend fourni : connexion, tests et captures](04_dashboard_frontend.md)
- [Rapport français illustré, HTML](rapport_fr/rapport.html)
- [Rapport PDF prêt à partager](rapport_fr/captures/20261205T103341Z/rapport.pdf)
- [Captures réelles : dashboard, Spark, HDFS et rapport](rapport_fr/captures/20261205T103341Z/)
- [Audit initial et provenance des contributions](01_audit_initial.md)
- [Architecture, interfaces et commandes](02_architecture_et_execution.md)
- [Résultats réels, incidents et limites](03_resultats_validation.md)
- [Pipelines complets et empreintes](../../artifacts/week7/README.md)
- [Preuves du test complet](evidence/week7-final-20261204/final_acceptance.json)

## Bilan vérifié

126 tests PASS : 106 ingestion/contrat et 20 ML historiques. Kafka réel vérifié
sur 10, 100 puis 1 000 messages. Le parcours complet conserve 1 110 commandes
et leurs prédictions ; dix doublons et deux messages invalides sont isolés.
HDFS contient 1 122 messages bruts, 1 110 commandes silver et 12 rejets.
Le checkpoint conserve la même identité sur cinq exécutions Spark.
L'arrêt/redémarrage de la pile conserve les données des trois systèmes.

Random Forest est choisi sur validation ; F1 retard du test séparé : 0,67271,
ROC-AUC : 0,72585. Les artefacts historiques sont préservés.

## Relancer dans un environnement neuf

```powershell
git branch --show-current
py -3.12 -m venv .venv
.venv/Scripts/python.exe -m pip install -r infra/week7/requirements-dev.txt
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/start_all.ps1 -Build
Expand-Archive -LiteralPath artifacts/week7/week7-full-20261204.zip -DestinationPath tmp/week7/models
.venv/Scripts/python.exe -m integration.run_acceptance --model-manifest tmp/week7/models/week7-full-20261204/manifest.json --run-id ma-validation
```

Le test complet exige un topic initialement vide dans cette pile isolée. Pour
reprendre une exécution interrompue, utiliser son identifiant et `--resume`.
Ne pas supprimer les données d'une exécution réussie pour contourner ce contrôle.
Ne pas utiliser `Expand-Archive -Force` sur des modèles existants.

Pour les tests ML historiques, après l'arrêt des jobs de traitement :

```powershell
docker --context desktop-linux compose --env-file .env.week7 -f infra/week7/compose.yml exec -T spark-client python3 -m pip install -r infra/week7/requirements-runtime-test.txt
docker --context desktop-linux compose --env-file .env.week7 -f infra/week7/compose.yml exec -T -e PYTHONPATH=/workspace:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip -e "PYSPARK_SUBMIT_ARGS=--master local[1] --driver-memory 512m pyspark-shell" spark-client python3 -m pytest tests/test_ml.py -q
```

Accès locaux : dashboard `http://127.0.0.1:18501`, Spark `http://127.0.0.1:18080`,
HDFS `http://127.0.0.1:19870`. Le dashboard affiche 440 risques prédits parmi les
1 110 commandes de l'essai, soit environ 39,6 % ; ce n'est pas un taux de retards
réellement observés.

Arrêter uniquement ce projet avec `scripts/stop_all.ps1` ; ses volumes sont
conservés. `.env.week7` est généré localement et ne doit jamais être versionné.
La mission reçue étant tronquée au milieu de la phase 6, les exigences absentes
ne sont pas couvertes par ce bilan.
