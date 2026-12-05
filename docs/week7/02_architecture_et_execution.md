# Architecture finale et procédure reproductible

## Périmètre

Cette intégration complète le travail collectif dans un nouveau clone et sur `integration/week7-final`. Les scripts historiques sont conservés. L'infrastructure de démonstration est isolée sous le nom Docker Compose `supply-chain-week7` ; aucun volume d'un autre projet n'est supprimé.

```mermaid
flowchart LR
  A[DataCo réel : events.csv] --> B[Producteur Membre 2]
  B -->|JSON : contrat existant| K[Kafka : supply_chain_events]
  K --> S[Spark Structured Streaming]
  S --> V[Validation et dédoublonnage]
  S --> H[HDFS bronze : messages et offsets]
  V -->|acceptés| P[HDFS silver : Parquet]
  V -->|invalides ou doublons| Q[HDFS quarantaine : motifs et offsets]
  V --> M[Pipeline Spark ML complet]
  M --> D[(PostgreSQL : prédictions et registre)]
  D --> U[Dashboard français]
  P --> SQL[Analyses Spark SQL]
  S <--> C[Checkpoint HDFS]
```

## Interfaces et responsabilités

| Interface | Convention conservée | Complément semaine 7 |
|---|---|---|
| Ingestion → Kafka | Contrat Membre 2, clé `event_id`, topic `supply_chain_events` | Broker local isolé `127.0.0.1:39092` |
| Kafka → Spark | `streaming.schema.EVENT_SCHEMA`, `clean_events` | Validation avant conversion, motifs de rejet, conservation des offsets |
| Spark → HDFS | Parquet et partition `event_date` | Vrais chemins `hdfs://namenode:9000/week7/<run>/...` |
| ML | Logistic Regression, Random Forest, GBT ; métriques et sélection existantes | Pipelines complets, prétraitement appris uniquement sur train |
| Spark → PostgreSQL | `sql/init.sql`, `prediction_events`, unicité événement/version | Registre durable des événements et transactions par micro-batch |
| PostgreSQL → écran | Vues `v_week5_*` du travail collectif | Application en lecture seule, sans données de remplacement |

Les champs métier ne sont pas étendus. Le registre SQL ajoute uniquement des informations techniques : provenance Kafka, empreinte métier, identifiant d'exécution et de micro-batch.

## Reprise et doublons

Une empreinte SHA-256 porte sur les champs métier du contrat, hors `ingestion_time` et métadonnées de replay. Un même ID et une même empreinte constituent un doublon ; un ID déjà présent avec une autre empreinte constitue un conflit. Les deux cas sont dirigés vers la quarantaine avec leurs coordonnées Kafka.

`foreachBatch` possède une garantie au moins une fois. La paire `(run_id, batch_id)` est enregistrée dans PostgreSQL dans la transaction qui insère les événements et les prédictions. Après un commit, la répétition du micro-batch est ignorée. Les fichiers HDFS utilisent un chemin déterministe par exécution et micro-batch ; une reprise avant commit peut réécrire uniquement ce chemin.

Il ne s'agit pas d'une transaction distribuée HDFS/PostgreSQL : les fichiers HDFS peuvent être visibles avant le commit SQL. L'analyse SQL fournie lit uniquement les chemins des micro-batches enregistrés comme validés. Un verrou transactionnel sérialise les écritures. La collecte vers le driver est bornée à 1 000 messages par micro-batch ; cette démonstration doit évoluer vers des écritures distribuées pour de gros volumes.

## Modèles et absence de fuite

Les anciens artefacts sont préservés. Certains modèles du dépôt ne contiennent pas leurs fichiers de données et ne peuvent pas être rechargés ; la nouvelle exécution sauvegarde donc des pipelines complets dans `tmp/week7/models/<version>`.

Variables explicatives : mode d'expédition, pays, région, marché et durée prévue. Les durées réelles, le retard observé, le statut final, les dates de livraison et la cible sont exclus des features. La cible est `late_delivery_risk`. La séparation par hash de commande utilise des proportions 70/15/15 et une graine 42. L'encodage et l'imputation sont appris seulement sur train. Le choix se fait sur validation avant toute évaluation du test.

Les paramètres sont fixes et bornés, consignés dans le manifeste. Aucun tuning exhaustif n'est revendiqué. Le découpage n'est pas chronologique ; les métriques ne prouvent donc pas la résistance à une dérive temporelle. La préparation historique complète certaines cibles manquantes par zéro : cette limite reste documentée.

## Commandes PowerShell

Depuis le nouveau clone :

```powershell
git branch --show-current
py -3.12 -m venv .venv
.venv/Scripts/python.exe -m pip install -r ingestion/requirements-dev.txt psycopg2-binary==2.9.10
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/start_all.ps1 -Build
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/check_health.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/train_models.ps1 -Version week7-nouvelle-execution
.venv/Scripts/python.exe -m integration.run_acceptance --model-manifest tmp/week7/models/week7-nouvelle-execution/manifest.json
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/stop_all.ps1
```

Le script de démarrage génère `.env.week7` si nécessaire et ne l'affiche pas. Ne jamais versionner ce fichier. L'arrêt utilise `compose stop` et conserve les volumes.

Le test d'acceptation exige un topic initialement vide dans ce projet isolé. Il refuse de supprimer les données d'une exécution précédente. Les lots contiennent 10, 100 et 1 000 commandes réelles distinctes, soit 1 110 au total. Les 10 doublons et les 2 messages invalides ajoutés ensuite sont des injections de test explicites.

Le mode `availableNow` utilise réellement `readStream`, les offsets Kafka et un checkpoint HDFS. Chaque invocation traite les messages disponibles puis s'arrête. `scripts/run_pipeline.ps1 -Continuous` permet une exécution continue avec un déclenchement toutes les cinq secondes.

## Accès locaux

| Service | Adresse |
|---|---|
| Kafka externe | `127.0.0.1:39092` |
| PostgreSQL | `127.0.0.1:15432`, base `supply_chain_db` |
| HDFS NameNode | `http://127.0.0.1:19870` |
| Spark master | `http://127.0.0.1:18080` |
| Dashboard | `http://127.0.0.1:18501` |

Ces services sont destinés à la validation locale : un broker, un DataNode, réplication 1, sans démonstration de haute disponibilité. Les ports publiés sont limités à la boucle locale.

Les résultats réels et les échecs sont dans `docs/week7/evidence/`. La présence d'un script ou d'un diagramme ne constitue pas une preuve de réussite : seules les sorties d'exécution et les assertions passées permettent de conclure.

## Adaptation du script Membre 4

Le script `spark/jobs/04_evaluate.py` est repris de `team/feature/member4-week6` (`c52cd66`). Les adaptations nécessaires sont limitées : master et mémoire déterminés par `spark-submit`, nom du modèle fourni explicitement, refus d'un jeu vide et d'un répertoire de sortie déjà présent, AUC exacte (`numBins=0`). Les formules et la matrice de confusion du membre sont conservées. Le nouveau pipeline exporte les prédictions du test séparé afin de permettre une évaluation croisée sur les mêmes lignes.

Pour reprendre un test d'acceptation interrompu : ajouter `--resume --run-id <identifiant-initial>` avec le même manifeste. Les publications confirmées ne sont pas répétées ; une situation ambiguë après une publication sans preuve complète provoque un arrêt pour examen des offsets.

## Interprétation des résultats

Les lots d'intégration reprennent les premières commandes du CSV pour tester les interfaces. Ils peuvent recouper l'entraînement : aucune métrique de généralisation n'est calculée sur ce replay. Les scores ML publiés proviennent exclusivement des 9 821 commandes du test séparé, après sélection sur validation.

Les échecs de construction sont conservés : versions Python incompatibles, dépendances ML manquantes, conflit de construction partagée, interruption réseau et délai du superviseur. Un code 124 décrit la fin de la surveillance ; un processus Docker distant peut continuer. L'image achevée a donc fait l'objet d'un contrôle d'import séparé avant son utilisation.

Les archives complètes des modèles sont disponibles dans `artifacts/week7/`, avec leur SHA-256. Il est possible de les extraire sans réentraîner. Le script d'évaluation repris du Membre 4 a obtenu les mêmes métriques que le pipeline, à une tolérance de 1e-10.
