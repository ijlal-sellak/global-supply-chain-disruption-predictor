"""Build the French report and PDF from completed, measured outputs."""
import hashlib
import importlib.metadata
import json
import math
import re
from pathlib import Path
from xml.etree import ElementTree
from xml.sax.saxutils import escape


def main():
    root = Path('ml/results')
    read = lambda name: json.loads((root / name).read_text(encoding='utf-8'))
    results, metadata = read('model_comparison.json'), read('experiment_metadata.json')
    stats, chosen = metadata['data'], read('selected_model.json')['model']
    validation = read('validation_comparison.json')
    smoke = read('inference_smoke.json')
    tests = ElementTree.parse(root / 'tests.xml').getroot()
    suites = [tests] if tests.tag == 'testsuite' else list(tests.iter('testsuite'))
    test_counts = {k: sum(int(s.attrib.get(k, 0)) for s in suites) for k in ('tests', 'failures', 'errors', 'skipped')}
    if test_counts['failures'] or test_counts['errors'] or not test_counts['tests']:
        raise ValueError('A successful executed test suite is required before generating the final report')
    reevaluation = {r['model']: r for r in read('reevaluation.json')}
    for result in results:
        for key, value in reevaluation[result['model']].items():
            if key != 'model' and not math.isclose(result[key], value, rel_tol=1e-12, abs_tol=1e-12):
                raise ValueError(f'Reloaded evaluation differs: {result["model"]}/{key}')
        if sum(result[k] for k in ('tn', 'fp', 'fn', 'tp')) != stats['test']['rows']:
            raise ValueError('Confusion counts do not cover the complete test dataset')
    (root / 'final_verification.json').write_text(json.dumps(dict(tests=test_counts,
        reloaded_metrics_match=True, models=len(results), test_rows=stats['test']['rows']), indent=2), encoding='utf-8')
    environment = {package: importlib.metadata.version(package) for package in ('numpy', 'matplotlib', 'pytest', 'reportlab')}
    environment.update(read('spark_smoke.json'))
    relevant = {'numpy', 'matplotlib', 'pytest', 'reportlab', 'pillow', 'cycler', 'fonttools',
                'kiwisolver', 'packaging', 'pyparsing', 'python-dateutil', 'six'}
    environment['installed_distributions'] = dict(sorted((dist.metadata['Name'], dist.version)
        for dist in importlib.metadata.distributions()
        if dist.metadata.get('Name', '').lower() in relevant))
    (root / 'environment.json').write_text(json.dumps(environment, indent=2), encoding='utf-8')
    manifest = []
    for file in sorted(Path('ml/models').rglob('*')):
        if file.is_file():
            manifest.append(dict(path=str(file), bytes=file.stat().st_size, sha256=hashlib.sha256(file.read_bytes()).hexdigest()))
    (root / 'model_manifest.json').write_text(json.dumps(manifest, indent=2), encoding='utf-8')
    selected = next(r for r in results if r['model'] == chosen)
    table = '| Modèle | Accuracy | Précision retard | Rappel retard | F1 retard | F1 pondéré | ROC-AUC | PR-AUC | Temps (s) |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|\n'
    for r in results:
        table += '| ' + r['model'] + ' | ' + ' | '.join(f"{r[k]:.4f}" for k in ('accuracy', 'precision_late', 'recall_late', 'f1_late', 'weighted_f1', 'roc_auc', 'pr_auc', 'training_seconds')) + ' |\n'
    confusion = '| Modèle | TN | FP | FN | TP |\n|---|---:|---:|---:|---:|\n'
    for r in results:
        confusion += '| ' + r['model'] + ' | ' + ' | '.join(str(r[k]) for k in ('tn', 'fp', 'fn', 'tp')) + ' |\n'
    val_table = '| Candidat | F1 retard validation | Rappel validation | PR-AUC validation |\n|---|---:|---:|---:|\n'
    for r in validation:
        val_table += f"| {r['model']} | {r['f1_late']:.4f} | {r['recall_late']:.4f} | {r['pr_auc']:.4f} |\n"
    prevalence = stats['test']['classes']['1'] / stats['test']['rows']
    baseline_f1 = 2 * prevalence / (1 + prevalence)
    baseline_note = ('Le F1 du modèle choisi est inférieur à celui de cette référence toujours positive. '
                     'Ce résultat est une limite explicite du seuil fixe : le choix conserve une précision supérieure '
                     'et des vrais négatifs, plutôt que de déclencher une alerte pour chaque commande. '
                     'Une étude ultérieure des seuils devra utiliser une validation dédiée.'
                     if selected['f1_late'] < baseline_f1 else
                     'Le F1 du modèle choisi dépasse aussi celui de la référence toujours positive.')
    top_features = '\n'.join('- ' + name + ' : ' + ', '.join(f"`{v['name']}` ({v['importance']:.3f})"
                    for v in sorted(values, key=lambda x: x['importance'], reverse=True)[:3])
                    for name, values in read('feature_importance.json').items())
    model_bytes = sum(r['bytes'] for r in manifest)
    text = f'''# Global Supply Chain Disruption Predictor — Week 3: Spark ML Training and Model Evaluation

**Aya SDOUR — Member 3 — Machine Learning**

École des Sciences de l'Information, Rabat — Big Data Plateformes & Big Data Analytics

Encadrante : Pr. El Ghali Btihal — Année universitaire 2026–2027

Exécution UTC : {metadata['timestamp_utc']}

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
| Train | {stats['train']['rows']} | {stats['train']['distinct_orders']} | {stats['train']['classes']['0']} | {stats['train']['classes']['1']} |
| Test | {stats['test']['rows']} | {stats['test']['distinct_orders']} | {stats['test']['classes']['0']} | {stats['test']['classes']['1']} |

Ces nombres proviennent de lectures `spark.read.parquet` et d'agrégations Spark, non d'une reprise des chiffres du rapport amont. Les chemins sont `artifacts/processed/train/` et `artifacts/processed/test/`. La cible numérique `late_delivery_risk` est conservée telle que fournie : 1 pour le retard historique, 0 sinon. Elle n'est jamais recalculée depuis `delay_days`.

Le vecteur `features` est un `VectorUDT` de {stats['train']['dimensions']} composantes. Le schéma complet est exporté dans `ml/results/input_schema.json` ; son empreinte SHA-256 pour train est `{stats['train']['schema_sha256']}`. Les schémas train/test sont identiques. Les contrôles de labels, vecteurs, dimensions et valeurs non finies ont abouti sans anomalie. Les comptes de valeurs nulles par colonne sont dans `data_validation.json`.

![Distribution des classes](../../ml/results/figures/class_distribution.png)

Figure 1 — Distribution observée, sans rééquilibrage ni rééchantillonnage du test.

## 6. Features et prévention de la fuite

Les entrées réelles sont `scheduled_shipping_days`, `shipping_mode`, `destination_country`, `destination_region`, `market`. `order_item_quantity`, cité comme possibilité dans le script amont, n'est pas disponible et ne figure pas dans le vecteur. L'imputation moyenne produit une composante numérique ; quatre indexeurs et encodeurs one-hot produisent les autres composantes. Les noms sont issus des métadonnées Spark, jamais inventés.

L'instant visé est la création de commande : délai contractuel, niveau de service et destination sont supposés disponibles. Il reste à confirmer en production que ces champs n'ont pas été révisés après coup. `delivery_status`, `actual_shipping_days`, `delay_days`, `delay_hours`, les horodatages de livraison et la cible sont exclus du vecteur. `order_id` sert au contrôle des partitions, pas à la prédiction.

Commandes partagées train/test : **{stats['shared_orders']}**. Le split amont est aléatoire groupé par identifiant, graine 42, et non chronologique. Aucun nouveau split train/test n'a été créé. Une validation temporelle ultérieure sera nécessaire pour apprécier la généralisation à de nouvelles périodes.

## 7. Environnement exécuté

| Composant | Version |
|---|---|
| Spark / PySpark | {metadata['spark']} |
| Python | {metadata['python']} |
| Java | {metadata['java']} |
| NumPy | {environment['numpy']} |
| Matplotlib | {environment['matplotlib']} |
| pytest | {environment['pytest']} |
| ReportLab | {environment['reportlab']} |

L'exécution utilise Windows natif depuis PowerShell, deux threads Spark locaux, 2 Gio de mémoire pilote, quatre partitions shuffle et le fuseau de session UTC. Ce réglage ne prouve pas le fuseau des horodatages historiques. Le smoke test `spark.range(10).count() == 10` a réussi avant l'entraînement. Le wrapper `ml/run_windows.ps1` réutilise Spark déjà installé et configure uniquement son processus. Le système de fichiers local est `{metadata['filesystem']}`.

Les métadonnées Parquet et pipeline amont annoncent Spark 4.3.0, contre 4.0.1 dans la documentation de nettoyage et 3.5 dans Compose. Le runtime exécuté correspond exactement aux métadonnées amont. Les modèles finaux sont sauvegardés/rechargés dans cette même version ; leur compatibilité avec le streaming Compose 3.5 n'est pas acquise.

## 8. Régression logistique

Ce modèle estime une probabilité via une fonction logistique d'une combinaison linéaire des composantes. Paramètres : `maxIter=100`, régularisation L2 `regParam=0.01`, `elasticNetParam=0`, `tol=1e-6`, standardisation Spark par défaut. C'est une référence simple et régularisée pour les nombreuses variables indicatrices ; elle ne modélise pas directement les interactions non linéaires.

## 9. Random Forest

La forêt agrège 80 arbres, profondeur maximale 6, `maxBins=32`, graine 42. Elle permet des interactions entre niveau de service, délai contractuel et destinations, tout en limitant la profondeur. L'importance exportée mesure la réduction d'impureté ; elle n'est ni causale ni une preuve d'effet métier et peut être biaisée par les catégories.

## 10. Gradient-Boosted Trees

Le GBT ajoute séquentiellement 40 arbres, profondeur 4, pas `stepSize=0.1`, `maxBins=32`, graine 42. Il corrige progressivement les erreurs de classement, au prix d'un ajustement séquentiel et d'une complexité supérieure. Le classifieur est le `GBTClassifier` de PySpark, sans substitution par une bibliothèque locale.

## 11. Protocole d'entraînement et de sélection

Le train original est réparti par hash d'identifiant : `pmod(xxhash64(cast(order_id as string), lit(42)), 5)`. Le groupe 0 devient validation ; les quatre autres deviennent ajustement des candidats. Cette règle conserve les commandes groupées et ne dépend pas de l'ordre des lignes. Effectifs : {metadata['selection_data']['fit']['rows']} pour l'ajustement, {metadata['selection_data']['validation']['rows']} pour la validation.

Les hyperparamètres sont fixés à l'avance. Les trois familles sont comparées sur cette seule validation ; le choix est enregistré avant de calculer les métriques test. Chaque modèle est ensuite réajusté sur tout le train original. Aucune recherche d'hyperparamètres ni optimisation de seuil sur test n'est effectuée. Une recherche plus large n'a pas été ajoutée à ces baselines.

Le prétraitement livré avait déjà été ajusté sur tout train. La validation a donc participé à l'estimation non supervisée des moyennes et vocabulaires amont ; cette réserve limite la pureté de la comparaison interne. Le test reste hors ajustement. Refaire le prétraitement aurait contredit l'objectif de consommer les vecteurs préparés et introduit un autre contrat de features.

{val_table}

## 12. Métriques

Au seuil 0,5 : précision retard = TP/(TP+FP), rappel retard = TP/(TP+FN), F1 retard = 2TP/(2TP+FP+FN). Une division par zéro retourne 0 pour ces scores ; un ensemble vide est refusé. Accuracy = (TP+TN)/N. Le F1 pondéré moyenne les F1 des deux classes selon leur effectif et reste distinct du F1 positif.

ROC-AUC et PR-AUC sont calculées par `BinaryClassificationEvaluator` sur `rawPrediction`, avec `numBins=0` pour éviter le sous-échantillonnage des seuils. PR-AUC désigne l'aire Spark sous la courbe précision-rappel, et non une métrique renommée « average precision ». Les courbes sont construites à partir des probabilités réellement prédites, regroupées à score égal. Le temps chronométré couvre seulement `fit`.

## 13. Résultats réels sur test

{table}

Les résultats complets, sans arrondi de présentation, sont dans `ml/results/model_comparison.csv` et `.json`. Les paramètres effectifs, chemins, empreintes des sources et comptes sont dans `experiment_metadata.json`.

![Comparaison](../../ml/results/figures/model_comparison.png)

Figure 2 — Comparaison descriptive sur le test indépendant ; ce graphique n'a pas servi à régler les modèles.

## 14. Matrices de confusion

{confusion}

![Matrice LR](../../ml/results/figures/confusion_logistic_regression.png)

![Matrice RF](../../ml/results/figures/confusion_random_forest.png)

![Matrice GBT](../../ml/results/figures/confusion_gbt.png)

Figures 3 à 5 — Lignes : classes réelles ; colonnes : classes prédites. La classe 1 est le retard.

## 15. Analyse comparative et modèle retenu

Le modèle retenu sur validation est **{chosen}**. La règle maximise le F1 retard, puis le rappel, puis la PR-AUC en cas d'égalité. Un candidat doit conserver des vrais négatifs et dépasser la précision de la stratégie « toujours retard ». Cette règle équilibre la détection et la charge d'alertes sans inventer un coût financier des erreurs.

Sur test, le modèle choisi détecte {selected['tp']} retards et en manque {selected['fn']}, avec {selected['fp']} fausses alertes et {selected['tn']} vrais négatifs. Son rappel vaut {selected['recall_late']:.2%} et sa précision {selected['precision_late']:.2%}. La stratégie toujours positive aurait un rappel de 100 %, une précision de {prevalence:.2%} et un F1 de {baseline_f1:.4f}. Les résultats ne justifient donc pas de confondre rappel élevé et utilité opérationnelle.

{baseline_note}

![ROC](../../ml/results/figures/roc_curves.png)

![Précision-rappel](../../ml/results/figures/pr_curves.png)

Figures 6 et 7 — Courbes calculées sur les scores du test, avec références aléatoire et prévalence. Les écarts ponctuels entre modèles ne constituent pas une preuve de significativité statistique ; aucun intervalle de confiance n'a été calculé.

## 16. Interprétation des arbres

![Importance RF](../../ml/results/figures/importance_random_forest.png)

![Importance GBT](../../ml/results/figures/importance_gbt.png)

Figures 8 et 9 — Les douze composantes les plus importantes selon la réduction d'impureté. Les noms sont ceux du vecteur Spark original. Les indicatrices d'un même champ sont séparées ; il ne faut pas assimiler leur rang individuel à l'importance globale d'un pays ou à une causalité.

Les trois premières composantes mesurées de chaque modèle sont :

{top_features}

## 17. Sauvegarde et rechargement

Les trois modèles sont enregistrés dans `ml/models/`, dans des sous-dossiers distincts. Taille locale totale : {model_bytes:,} octets, fichiers techniques inclus. Ils sont exclus de Git par `ml/.gitignore` et remis via copie complète ou stockage d'artefacts approuvé. Le manifeste `model_manifest.json` permet de vérifier l'intégrité.

`LogisticRegressionModel.load`, `RandomForestClassificationModel.load` et `GBTClassificationModel.load` sont employés selon le type. Pour chaque modèle, vingt commandes de test donnent exactement les mêmes sorties avant et après rechargement ; preuves : `reload_checks.json`. Le smoke test séparé du modèle retenu a produit {smoke['rows']} lignes et le statut `{smoke['status']}`.

## 18. Préparation de l'intégration streaming

Le classifieur attend le vecteur existant, sans label obligatoire à l'inférence. `ml.predict.predict` conserve les identifiants disponibles et expose `prediction: int`, `probability_late: double`. Dans un futur `foreachBatch`, le modèle peut être chargé une fois côté pilote. Il faudra ajouter version du modèle, traçabilité et écriture idempotente dans le sink.

Pour des événements bruts, il faut d'abord récupérer le pipeline original complet, le charger dans un runtime compatible et vérifier la parité des vecteurs sur des commandes de référence. Aucun ordre catégoriel ne doit être réinventé. Le contrat détaillé figure dans `handoff_membre_4.md`. Le pipeline actuellement versionné est incomplet : l'inférence brute reste bloquée, même si l'inférence sur vecteurs a réussi.

## 19. Tests et preuves d'exécution

Résultat pytest : {test_counts['tests']} cas, {test_counts['failures']} échecs, {test_counts['errors']} erreurs, {test_counts['skipped']} ignorés. Le fichier `ml/results/tests.xml` est la preuve automatisée. Les tests couvrent schéma, colonne absente, labels invalides, jeu vide, classe manquante, vecteurs nuls/non finis/incohérents, contamination d'identifiants, calcul des métriques, sélection non triviale, configuration reproductible, sauvegarde/rechargement et sortie d'inférence.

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
'''
    target = Path('docs/semaine_3/rapport_membre_3_aya_sdour.md')
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding='utf-8')
    render_pdf(target)
    print(f'Report and PDF generated: {target}')


def render_pdf(path):
    from reportlab.lib import colors
    from reportlab.lib.styles import getSampleStyleSheet
    from reportlab.lib.pagesizes import A4
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Image, Table, TableStyle, Preformatted, PageBreak
    styles = getSampleStyleSheet()
    styles['BodyText'].fontSize = 9
    styles['BodyText'].leading = 13
    styles['Code'].fontSize = 7
    styles['Code'].leading = 10
    story, code, table, paragraph = [], None, [], []

    def inline(value):
        value = escape(value)
        value = re.sub(r'\*\*(.+?)\*\*', r'<b>\1</b>', value)
        value = re.sub(r'`([^`]+)`', r'<font name="Courier">\1</font>', value)
        return re.sub(r'\[([^]]+)\]\(([^)]+)\)', r'\1', value)

    def flush():
        if paragraph:
            story.append(Paragraph(inline(' '.join(paragraph)), styles['BodyText']))
            story.append(Spacer(1, 6))
            paragraph.clear()
        if table:
            rows = [[Paragraph(inline(c.strip()), styles['BodyText']) for c in row.strip('|').split('|')]
                    for row in table if not re.match(r'^\|[-:| ]+\|$', row)]
            item = Table(rows, repeatRows=1, hAlign='LEFT', colWidths=[480 / len(rows[0])] * len(rows[0]))
            item.setStyle(TableStyle([('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#e8eef5')),
                                      ('GRID', (0, 0), (-1, -1), .3, colors.lightgrey), ('VALIGN', (0, 0), (-1, -1), 'TOP')]))
            story.extend([item, Spacer(1, 10)])
            table.clear()

    for line in path.read_text(encoding='utf-8').splitlines():
        if line.startswith('```'):
            flush()
            if code is None:
                code = []
            else:
                story.extend([Preformatted('\n'.join(code), styles['Code']), Spacer(1, 8)])
                code = None
        elif code is not None:
            code.append(line.replace('→', '->').replace('↓', 'v'))
        elif line.startswith('|'):
            if paragraph:
                flush()
            table.append(line)
        elif line.startswith('#'):
            flush()
            if line.startswith('## 1.'):
                story.append(PageBreak())
            level = len(line) - len(line.lstrip('#'))
            story.append(Paragraph(inline(line.lstrip('# ')), styles['Title' if level == 1 else 'Heading2']))
        elif line.startswith('!['):
            flush()
            image_path = path.parent / re.search(r'\]\(([^)]+)\)', line).group(1)
            item = Image(str(image_path))
            ratio = min(480 / item.imageWidth, 310 / item.imageHeight)
            item.drawWidth, item.drawHeight = item.imageWidth * ratio, item.imageHeight * ratio
            story.extend([item, Spacer(1, 10)])
        elif not line.strip():
            flush()
        else:
            paragraph.append(line)
    flush()

    def footer(canvas, doc):
        canvas.setFont('Helvetica', 8)
        canvas.drawString(40, 25, f'Aya SDOUR — Semaine 3 | {doc.page}')

    SimpleDocTemplate(str(path.with_suffix('.pdf')), pagesize=A4, rightMargin=40, leftMargin=40,
                      topMargin=40, bottomMargin=40, title='Semaine 3 — Spark ML — Aya SDOUR', author='Aya SDOUR').build(story, onFirstPage=footer, onLaterPages=footer)


if __name__ == '__main__':
    main()
