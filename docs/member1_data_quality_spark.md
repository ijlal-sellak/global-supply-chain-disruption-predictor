\# Contribution – Member 1 – SELLAK Ijlal

\## Qualité des données, Spark SQL et stockage



\## 1. Présentation de la contribution



Dans le cadre du projet \*\*Global Supply Chain Disruption Predictor\*\*, ma contribution porte sur la préparation, la vérification, le nettoyage et le stockage des données à l'aide d'Apache Spark.



L'objectif est de garantir la qualité des données avant leur exploitation dans les étapes suivantes du projet, notamment l'analyse et la prédiction des perturbations de la chaîne logistique.



Les principales tâches réalisées sont :



\- Chargement et exploration des données.

\- Vérification de la qualité des données (\*Data Quality Checks\*).

\- Nettoyage et préparation des données (\*Data Cleaning\*).

\- Stockage des données nettoyées au format Parquet.

\- Réalisation d'analyses avec Spark SQL.

\- Exportation des résultats pour leur exploitation ultérieure.



\## 2. Chargement des données (Data Ingestion)



Les données sources sont stockées dans le fichier :



`ingestion/data/processed/events.csv`



Le chargement est effectué avec Apache Spark à l'aide de `SparkSession` et de l'API DataFrame.



Un schéma explicite est utilisé afin de définir les types des différentes colonnes et d'assurer une lecture cohérente des données.



Cette étape permet notamment de :



\- Charger le fichier CSV.

\- Définir les types des colonnes.

\- Convertir les colonnes temporelles en types adaptés.

\- Explorer la structure générale du jeu de données.



\## 3. Vérification de la qualité des données (Data Quality Checks)



Après le chargement, plusieurs contrôles sont effectués pour évaluer la qualité du jeu de données.



\### 3.1. Dimensions du jeu de données



Le jeu de données contient initialement :



\- \*\*65 752 lignes\*\*

\- \*\*15 colonnes\*\*



\### 3.2. Contrôles effectués



Les vérifications portent sur :



| Contrôle | Résultat |

|---|---|

| Valeurs nulles | Aucune valeur nulle détectée |

| Identifiants de commande manquants | 0 |

| Identifiants dupliqués | 0 |

| Incohérences entre les dates | 0 |

| Valeurs invalides de `late\_delivery\_risk` | 0 |

| Valeurs invalides de `shipping\_day` | 0 |

| Dates de livraison manquantes | 0 |



Ces contrôles permettent de confirmer que les données présentent une structure cohérente pour les traitements ultérieurs.



\### 3.3. Analyse des retards



Les colonnes `delay\_days` et `delay\_hours` sont également vérifiées.



Les résultats obtenus sont :



\- Retard minimal : -2 jours.

\- Retard maximal : 4 jours.

\- Retard moyen : environ 0,567 jour.

\- Nombre de retards négatifs : 15 787.



Les valeurs négatives correspondent à des livraisons effectuées avant la date prévue. Elles sont conservées, car elles représentent des informations métier valides.



\## 4. Nettoyage des données (Data Cleaning)



Une étape de nettoyage est appliquée afin de garantir la cohérence des données.



Les opérations principales sont :



\- Suppression des lignes dont `order\_id` est manquant.

\- Suppression des doublons basés sur `order\_id`.

\- Conservation des observations présentant des retards négatifs, car elles correspondent à des livraisons anticipées.

\- Vérification de la cohérence des dates et des indicateurs de retard.



\### 4.1. Résultat du nettoyage



| Indicateur | Nombre de lignes |

|---|---:|

| Avant nettoyage | 65 752 |

| Après nettoyage | 65 752 |

| Lignes supprimées | 0 |



Aucune ligne n'a finalement été supprimée, puisque les contrôles n'ont révélé aucune anomalie nécessitant une suppression.



\## 5. Stockage des données au format Parquet



Après les opérations de préparation, les données nettoyées sont exportées au format \*\*Parquet\*\*.



Chemin de sortie :



`artifacts/processed/events\_cleaned/`



Le format Parquet est utilisé pour plusieurs raisons :



\- Format colonne adapté aux traitements analytiques.

\- Compression efficace.

\- Lecture sélective des colonnes.

\- Bonne compatibilité avec Apache Spark.

\- Performances intéressantes pour les traitements analytiques.



Une lecture du fichier Parquet après son exportation est également effectuée afin de vérifier que les données ont été correctement sauvegardées.



Le nombre de lignes après relecture est de \*\*65 752\*\*, ce qui confirme la réussite de l'exportation.



\## 6. Analyses avec Spark SQL



Une fois les données nettoyées et stockées, plusieurs analyses sont réalisées à l'aide de Spark SQL.



Le DataFrame est enregistré sous le nom de vue temporaire :



`supply\_chain\_events`



Cette vue permet d'exécuter des requêtes SQL directement sur les données.



Six analyses sont réalisées.



\### 6.1. Analyse du risque de retard



\*\*Objectif :\*\* déterminer la répartition des commandes selon leur indicateur de risque de retard.



Résultats :



| Indicateur | Nombre de commandes | Pourcentage |

|---|---:|---:|

| Risque = 0 | 29 704 | 45,18 % |

| Risque = 1 | 36 048 | 54,82 % |



\### 6.2. Analyse par pays



\*\*Objectif :\*\* comparer le risque de retard selon le pays de destination.



Les indicateurs calculés sont :



\- Nombre total de commandes.

\- Nombre de commandes présentant un risque de retard.

\- Retard moyen en jours.

\- Taux de risque de retard.



Un filtre `HAVING COUNT(\*) >= 30` est appliqué afin de ne conserver que les pays ayant au moins 30 commandes.



Cette restriction permet de limiter les interprétations basées sur des échantillons trop petits.



Parmi les pays présentant les taux les plus élevés dans les résultats obtenus :



| Pays | Commandes | Taux de risque |

|---|---:|---:|

| Somalie | 47 | 65,96 % |

| Mozambique | 75 | 65,33 % |

| Ouganda | 31 | 64,52 % |

| Israël | 89 | 64,04 % |

| Équateur | 97 | 63,92 % |



\### 6.3. Analyse par région



\*\*Objectif :\*\* étudier la répartition du risque de retard selon les régions de destination.



Les indicateurs calculés sont :



\- Nombre total de commandes.

\- Nombre de commandes à risque.

\- Retard moyen en jours.

\- Taux de risque de retard.



Cette analyse permet de comparer les différentes zones géographiques et d'identifier celles présentant des taux de risque relativement élevés.



\### 6.4. Analyse par mode d'expédition



\*\*Objectif :\*\* étudier la relation entre le mode d'expédition et le risque de retard.



Résultats :



| Mode d'expédition | Commandes | Taux de risque |

|---|---:|---:|

| First Class | 10 079 | 95,27 % |

| Second Class | 12 778 | 76,72 % |

| Same Day | 3 571 | 46,15 % |

| Standard Class | 39 324 | 38,13 % |



Ces résultats montrent une association entre le mode d'expédition et le risque de retard dans le jeu de données. Ils ne permettent cependant pas de conclure à une relation de causalité.



\### 6.5. Analyse du statut de livraison



\*\*Objectif :\*\* analyser la répartition des commandes selon leur statut de livraison.



| Statut | Nombre de commandes | Pourcentage |

|---|---:|---:|

| Late delivery | 36 048 | 54,82 % |

| Advance shipping | 15 127 | 23,01 % |

| Shipping on time | 11 722 | 17,83 % |

| Shipping canceled | 2 855 | 4,34 % |



\### 6.6. Analyse mensuelle



\*\*Objectif :\*\* étudier l'évolution des commandes au fil du temps.



Les indicateurs calculés sont :



\- Nombre total de commandes par mois.

\- Nombre de commandes présentant un risque de retard.

\- Retard moyen en jours.



Cette analyse permet d'explorer l'évolution temporelle des indicateurs de la chaîne logistique.



\## 7. Exportation des résultats



Les résultats des six analyses Spark SQL sont exportés au format CSV dans le dossier :



`artifacts/analysis/`



Les fichiers générés sont organisés comme suit :



| Dossier | Contenu |

|---|---|

| `01\_delivery\_risk` | Répartition du risque de retard |

| `02\_country\_analysis` | Analyse par pays |

| `03\_region\_analysis` | Analyse par région |

| `04\_shipping\_mode\_analysis` | Analyse par mode d'expédition |

| `05\_delivery\_status\_analysis` | Analyse des statuts de livraison |

| `06\_monthly\_analysis` | Analyse mensuelle |



Chaque analyse est enregistrée dans un dossier contenant un fichier CSV de résultats.



\## 8. Fichiers générés et organisation du projet



À l'issue de l'exécution des scripts PySpark et Spark SQL, plusieurs fichiers sont générés afin de conserver les données préparées et les résultats des analyses.



\### 8.1. Données nettoyées au format Parquet



Le traitement de qualité des données génère le dossier suivant :



`artifacts/processed/events\_cleaned/`



Ce dossier contient notamment :



\- Un fichier de données au format `.parquet`, contenant les 65 752 enregistrements nettoyés.

\- Un fichier `\_SUCCESS`, indiquant que l'écriture des données s'est terminée correctement.

\- Des fichiers techniques `.crc`, utilisés par le système de fichiers Hadoop pour le contrôle d'intégrité.



\### 8.2. Résultats des analyses Spark SQL



Les six analyses Spark SQL génèrent les dossiers suivants dans `artifacts/analysis/` :



\- `01\_delivery\_risk/` : répartition du risque de retard.

\- `02\_country\_analysis/` : analyse par pays.

\- `03\_region\_analysis/` : analyse par région.

\- `04\_shipping\_mode\_analysis/` : analyse par mode d'expédition.

\- `05\_delivery\_status\_analysis/` : répartition des statuts de livraison.

\- `06\_monthly\_analysis/` : analyse mensuelle.



Chaque dossier contient notamment :



\- Un fichier `part-\*.csv` : les résultats de l'analyse correspondante.

\- Un fichier `\_SUCCESS` : confirmation de la réussite de l'exportation.

\- Des fichiers `.crc` : fichiers techniques de contrôle d'intégrité.



\### 8.3. Organisation des fichiers générés



```text

artifacts/

│

├── processed/

│   └── events\_cleaned/

│       ├── part-\*.parquet

│       └── \_SUCCESS

│

└── analysis/

&#x20;   ├── 01\_delivery\_risk/

&#x20;   │   └── part-\*.csv

&#x20;   ├── 02\_country\_analysis/

&#x20;   │   └── part-\*.csv

&#x20;   ├── 03\_region\_analysis/

&#x20;   │   └── part-\*.csv

&#x20;   ├── 04\_shipping\_mode\_analysis/

&#x20;   │   └── part-\*.csv

&#x20;   ├── 05\_delivery\_status\_analysis/

&#x20;   │   └── part-\*.csv

&#x20;   └── 06\_monthly\_analysis/

&#x20;       └── part-\*.csv

```



Ces fichiers permettent de conserver les données nettoyées ainsi que les résultats détaillés des analyses. Ils peuvent être consultés et réutilisés dans les étapes suivantes du projet, notamment pour la visualisation et la modélisation prédictive.



\## 9. Régénération des fichiers



Tous les fichiers générés peuvent être recréés à tout moment en exécutant les scripts PySpark correspondants depuis la racine du projet.



\### 9.1. Prérequis



Avant l'exécution, il faut disposer de :



\- Docker Desktop installé et démarré.

\- L'image Docker `apache/spark:4.0.1`.

\- Le fichier source `ingestion/data/processed/events.csv`.

\- Les scripts PySpark présents dans `spark/jobs/`.



\### 9.2. Étape 1 : Régénérer les données nettoyées



Exécuter la commande suivante depuis la racine du projet :



```cmd

docker run --rm -v "%cd%:/workspace" -w /workspace apache/spark:4.0.1 /opt/spark/bin/spark-submit spark/jobs/01\_data\_quality.py --input ingestion/data/processed/events.csv --out artifacts/processed

```



Cette commande permet de :



1\. Charger les données sources.

2\. Effectuer les contrôles de qualité.

3\. Appliquer les opérations de nettoyage.

4\. Générer les données nettoyées au format Parquet dans `artifacts/processed/events\_cleaned/`.



\### 9.3. Étape 2 : Régénérer les résultats Spark SQL



Une fois les données nettoyées générées, exécuter :



```cmd

docker run --rm -v "%cd%:/workspace" -w /workspace apache/spark:4.0.1 /opt/spark/bin/spark-submit spark/jobs/02\_spark\_sql\_analysis.py --input artifacts/processed/events\_cleaned --out artifacts/analysis

```



Cette commande permet de :



1\. Lire les données nettoyées au format Parquet.

2\. Exécuter les six requêtes Spark SQL.

3\. Générer les six dossiers de résultats CSV dans `artifacts/analysis/`.



\### 9.4. Résultat de la régénération



Après l'exécution des deux commandes, les fichiers Parquet et CSV sont recréés automatiquement.



Les résultats sont donc reproductibles et ne nécessitent pas de création manuelle des fichiers de sortie.



\*\*Remarque :\*\* les commandes doivent être exécutées dans l'ordre indiqué, car le deuxième script dépend des données Parquet générées par le premier.



\## 10. Technologies utilisées



\- \*\*Python\*\* : développement des scripts de traitement.

\- \*\*Apache Spark 4.0.1\*\* : traitement et préparation des données.

\- \*\*PySpark\*\* : utilisation de Spark avec Python.

\- \*\*Spark SQL\*\* : interrogation et analyse des données.

\- \*\*Parquet\*\* : stockage des données nettoyées.

\- \*\*CSV\*\* : exportation des résultats analytiques.

\- \*\*Docker\*\* : exécution de l'environnement Spark.



\## 11. Conclusion



Cette contribution a permis de mettre en place une première chaîne de traitement des données avec Apache Spark, depuis le chargement du fichier source jusqu'à l'exportation des résultats analytiques.



Les contrôles de qualité ont permis de vérifier la cohérence du jeu de données, tandis que les opérations de préparation ont produit un ensemble de données nettoyées et stockées au format Parquet.



Enfin, les analyses Spark SQL ont permis d'explorer les risques de retard selon plusieurs dimensions : pays, régions, modes d'expédition, statuts de livraison et périodes temporelles.



Les scripts et les commandes d'exécution permettent également de reproduire l'ensemble du traitement et de régénérer les fichiers de sortie.



Ces résultats constituent une base exploitable pour les prochaines étapes du projet, notamment la visualisation et la modélisation prédictive des perturbations de la chaîne logistique.

