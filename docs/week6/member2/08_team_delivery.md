# Livraison dans le dépôt collectif

La mission initiale indiquait le fork `ay0788/global-supply-chain-disruption-predictor`.
Les PR 1 et 2 citées dans le rapport et dans `results/git_delivery.json` concernent
exclusivement ce fork. Elles ne constituent pas une fusion dans le dépôt collectif.
La présente livraison corrige cette distinction après identification du dépôt
`ijlal-sellak/global-supply-chain-disruption-predictor` par l'utilisateur.

## Intégration et préservation

- Base collective inspectée : `dc66eb8d7a553412b62f3322cfdc16f7f171fdf8`.
- Contribution reprise : `dec7ffee7ece2b5117255e91022d7352bb3da10e`.
- Branche de livraison : `feature/member2-week6` ; historique précédent conservé.
- Trois conflits add/add résolus dans `ingestion/README.MD`, `producer.py` et
  `validate_events.py`. La comparaison préalable confirme que la version semaine 6
  ajoute ses extensions à la version collective ; les fonctions historiques restent présentes.
- Aucun fichier collectif supprimé. README racine, streaming, Spark, ML, batch,
  infrastructure, base de données et dashboard conservés tels que dans la base collective.
- `.gitignore` conserve ses règles collectives et ajoute les exclusions d'environnements.
- Le rapport Markdown est normalisé en LF ; le contenu expérimental et le PDF sont conservés.

## Validation après intégration

Commande exécutée avec `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1` et `WEEK6_KAFKA=1` :

```powershell
tmp/week5-venv/Scripts/python.exe -m pytest tests/test_ingestion_week4.py tests/test_ingestion_week5.py tests/test_ingestion_week6.py tests/test_week6_integration.py -q
```

Résultat : **95 passed in 24.05s** : 90 tests unitaires et 5 tests Kafka réels.
Journal : [team_integration_tests.txt](results/team_integration_tests.txt).
Le schéma `streaming/schema.py` de la base collective a aussi passé
`inspect_schema(Path('streaming/schema.py'))` : 16 champs compatibles.

Les campagnes de performance précédentes ne sont pas présentées comme réexécutées :
leurs résultats et captures restent les preuves de la campagne initiale.
Les tests ML collectifs et le pipeline complet Spark/HDFS ne font pas partie de
cette revalidation ciblée. Certains tests collectifs exigent des artefacts Parquet
et une session Spark ; aucune réussite globale du projet n'est revendiquée.

Le contrôle des espaces porte sur le diff contre la base collective, afin de ne pas
modifier les espaces hérités du code des autres membres. L'état de la PR collective
est consultable sur GitHub ; les reçus historiques du fork restent archivés comme tels.
