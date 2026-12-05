# Pipelines complets semaine 7

Archive des trois pipelines réellement entraînés et rechargés sous Spark 3.5.7.
Elle contient les fichiers `metadata` et `data` de chaque étape, ainsi que les
manifestes et empreintes. Les prédictions de test et le dataset sont exclus.
Le fichier `manifest.json` voisin contient le SHA-256 de l'archive et les métriques.

Depuis PowerShell, dans un clone neuf où la destination n'existe pas :

```powershell
Expand-Archive -LiteralPath artifacts/week7/week7-full-20261204.zip -DestinationPath tmp/week7/models
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/run_pipeline.ps1 -RunId nouvelle-execution -ModelManifest tmp/week7/models/week7-full-20261204/manifest.json
```

Ne pas employer `-Force` sur une extraction contenant déjà des modèles.
Le manifeste `files.json` a été calculé avant archivage et mentionne aussi les
prédictions locales de test, exclues de ce paquet. Les artefacts historiques
restent inchangés.
