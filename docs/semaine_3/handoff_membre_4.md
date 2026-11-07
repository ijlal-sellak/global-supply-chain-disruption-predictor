# Passage au membre 4 — inférence semaine 4

**Responsable de ce livrable : Aya SDOUR, membre 3 ML (affectation semaine 3).** L'affectation du README historique correspond à une autre semaine et reste intacte.

1. Lire `ml/results/selected_model.json` pour le nom retenu. Copier **tout** le dossier correspondant sous `ml/models/`, avec `metadata/` et `data/`. Les modèles ne sont pas suivis par Git. Leur manifeste SHA-256 et leurs tailles sont dans `ml/results/model_manifest.json`.
2. Utiliser Spark/PySpark 4.3.0 et les versions dans `ml/results/environment.json`. L'expérience locale est lancée via `ml/run_windows.ps1`. Les modèles sont des classifieurs Spark ML, pas des `PipelineModel` : `ml.predict.load_model(nom, chemin)` choisit le bon chargeur.
3. Entrée : `features: VectorUDT` de dimension 196 dans l'ordre exact de `ml/results/data_validation.json`. Aucun label n'est requis pour prédire. Conserver `order_id`, `event_id`, `event_time` si disponibles pour tracer les sorties.
4. Sortie `ml.predict.predict(model, batch)` : identifiants présents, `prediction: int` (0/1), `probability_late: double` dans [0,1]. La probabilité est un score de modèle, sans calibration validée ; seuil 0,5. Ajouter au sink un identifiant de version du modèle, un horodatage d'inférence et une clé idempotente.
5. Dans `foreachBatch`, charger le modèle une seule fois côté pilote, puis appeler `predict`. Ce raccordement n'a pas été déployé ni testé contre Kafka/PostgreSQL ; le smoke test porte sur un batch Parquet compatible. Aucun module streaming de l'équipe n'a été modifié.

## Événements bruts : prérequis actuellement manquant

Le prétraitement attendu utilise `scheduled_shipping_days` numérique et `shipping_mode`, `destination_country`, `destination_region`, `market` textuels. `order_item_quantity` n'est pas présent dans le vecteur réellement livré. L'instant de prédiction visé est la création de commande ; ne pas utiliser les champs de livraison réelle ou les champs dérivés du résultat.

Après récupération du **pipeline original complet**, appliquer :

```python
from pyspark.ml import PipelineModel
from ml.predict import load_model, predict
features_pipeline = PipelineModel.load(complete_original_pipeline_path)
classifier = load_model(selected_name, classifier_path)
prepared = features_pipeline.transform(raw_batch)
output = predict(classifier, prepared)
```

Cette séquence est une instruction d'intégration, pas une exécution réussie sur le pipeline incomplet actuel. Avant utilisation, comparer les vecteurs produits sur des commandes de référence aux vecteurs Parquet existants, y compris catégories inconnues, valeurs nulles et dimensions. Le pipeline conservé utilise un indexeur `handleInvalid=keep` et un encodage one-hot `dropLast=true` ; l'inconnu correspond au vecteur nul dans chaque bloc catégoriel.

**Blocage constaté :** neuf dossiers de paramètres appris `stages/*/data/` manquent. Demander au propriétaire du prétraitement une archive complète ; ne pas réentraîner les indexeurs. Le pipeline annonce Spark 4.3.0 ; vérifier le chargement et la parité dans son runtime d'origine, puis aligner l'inférence. Les services Compose Spark 3.5 ne constituent pas une validation de compatibilité.

L'erreur immédiate de `PipelineModel.load` est un checksum de métadonnées invalide : les fins de ligne ont été converties en CRLF par Git Windows, contrairement aux `.crc` d'origine. L'audit `preprocessing_integrity.json` confirme qu'une normalisation LF retrouverait les CRC, sans modifier les fichiers. Transférer le pipeline original dans une archive binaire complète préserve ses octets et ses paramètres ; une correction des fins de ligne seule ne suffit pas.

La source Kafka actuelle rejoue des résultats historiques : `late_delivery_risk`, `actual_shipping_days`, `delay_days`, `delay_hours`, `delivery_status` sont des résultats, jamais des features. Les horodatages historiques n'ont pas de fuseau documenté. Aucune perturbation portuaire réelle ni mode mer/air n'est inféré de ces données.
