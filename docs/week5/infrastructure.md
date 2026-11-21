

\# Semaine 5 — Infrastructure et orchestration



\## Projet

Global Supply Chain Disruption Predictor



\## Responsable

Ijlal SELLAK — Membre 1 : Infrastructure et orchestration



\## 1. Objectif



L'objectif de cette cinquième semaine est de finaliser et de valider l'infrastructure Big Data du projet Global Supply Chain Disruption Predictor.



Le travail consiste à vérifier la disponibilité des services, leur communication, leur stabilité et la persistance des données après un redémarrage contrôlé.



Cette phase permet de garantir que l'environnement technique est opérationnel et reproductible pour les traitements Batch, Streaming et Machine Learning.



\## 2. Architecture de l'infrastructure



L'infrastructure est orchestrée avec Docker Compose et comprend huit conteneurs répartis entre quatre technologies principales.



\### 2.1. Hadoop HDFS



\- 1 NameNode : gestion des métadonnées du système de fichiers.

\- 2 DataNodes : stockage distribué des blocs de données.



\### 2.2. Apache Spark



\- 1 Spark Master : coordination des traitements distribués.

\- 2 Spark Workers : exécution des tâches de calcul.



Chaque Worker dispose de :

\- 1 cœur CPU.

\- 1 Go de mémoire RAM.



Version utilisée : Apache Spark 3.5.6.



\### 2.3. Apache Kafka



\- 1 broker Kafka.

\- Fonctionnement en mode KRaft.

\- Communication interne sur le port 9092.

\- Accès externe sur le port 9094.



Kafka permet l'ingestion des événements de la chaîne logistique en temps réel.



\### 2.4. PostgreSQL



\- 1 instance PostgreSQL 16.

\- Base de données : supply\_chain\_db.

\- Port interne : 5432.

\- Port local : 5433.



PostgreSQL permet le stockage des résultats structurés et des données produites par les traitements Spark.



\### 2.5. Réseau Docker



Tous les services communiquent à travers le réseau Docker :



bigdata-network



Ce réseau permet la résolution DNS entre les conteneurs et les communications internes.



\## 3. Configuration et orchestration



Le fichier principal de configuration est :



infra/docker-compose.yml



Il définit les services, les images Docker, les ports, les variables d'environnement, les volumes et le réseau.



\### 3.1. Politique de redémarrage



Les services utilisent la politique :



restart: unless-stopped



Cette configuration permet le redémarrage automatique des conteneurs selon les règles de Docker.



\### 3.2. Dépendances Spark



Des dépendances ont été ajoutées pour les deux Spark Workers :



depends\_on:

&#x20; - spark-master



Cette configuration impose l'ordre de démarrage initial entre le Spark Master et ses Workers.



Elle ne garantit cependant pas que le Master soit entièrement prêt avant le démarrage des Workers.



\### 3.3. Variables d'environnement



Deux fichiers sont utilisés :



\- .env : configuration locale contenant les valeurs réelles.

\- .env.example : modèle de configuration destiné aux utilisateurs du projet.



Les variables PostgreSQL documentées sont :



POSTGRES\_USER

POSTGRES\_PASSWORD

POSTGRES\_DB



Le fichier .env est exclu du suivi Git grâce au fichier .gitignore.



\## 4. Volumes et persistance



Cinq volumes Docker sont configurés :



\- namenode\_data : métadonnées HDFS.

\- datanode1\_data : blocs HDFS du premier DataNode.

\- datanode2\_data : blocs HDFS du deuxième DataNode.

\- kafka\_data : données du broker Kafka.

\- postgres\_data : données PostgreSQL.



Ces volumes permettent de conserver les données indépendamment du cycle de vie des conteneurs, tant qu'ils ne sont pas supprimés.



\## 5. Tests de validation



\### 5.1. Validation Docker Compose



Commande :



docker compose --env-file ..\\.env config --quiet



Résultat : PASS



La configuration Docker Compose a été validée sans erreur.



\### 5.2. Vérification des conteneurs



Commande :



docker compose --env-file ..\\.env ps -a



Résultat : PASS



Les huit conteneurs étaient actifs.



Le NameNode, les deux DataNodes et PostgreSQL ont été confirmés en état healthy.



\### 5.3. Vérification réseau



Des connexions TCP depuis le conteneur Spark Master ont été testées vers :



\- kafka:9092

\- postgres:5432



Résultat : PASS



Les deux services étaient accessibles depuis Spark Master.



\### 5.4. Validation Kafka



Un topic de test a été créé :



supply\_chain\_week5\_test



Un événement JSON a été envoyé :



{"event\_id":"infra-test-001","order\_id":1001,"source":"infra-week5"}



Le consommateur Kafka a récupéré le message.



Résultat : PASS



\### 5.5. Validation HDFS



Un dossier a été créé :



/week5/infra\_test



Un fichier de test a été écrit :



/week5/infra\_test/check.txt



Contenu :



Infrastructure Week 5 OK



La lecture du fichier avec hdfs dfs -cat a réussi.



Résultat : PASS



\### 5.6. Validation Spark



Deux tests SparkPi ont été réalisés :



\- Exécution locale avec local\[2].

\- Exécution distribuée sur spark://spark-master:7077.



Les deux traitements ont terminé leurs tâches avec succès.



Les logs des deux Spark Workers ont également confirmé leur enregistrement auprès du Spark Master.



Résultat : PASS



\### 5.7. Validation PostgreSQL



La disponibilité PostgreSQL a été vérifiée avec :



docker compose --env-file ..\\.env exec postgres pg\_isready



La base supply\_chain\_db était accessible.



Une table de test a été créée :



infra\_week5\_test



Un enregistrement a été inséré :



id = 1

component = PostgreSQL

status = PASS



La requête SELECT a confirmé la présence de cet enregistrement.



Résultat : PASS



\## 6. Tests de persistance après redémarrage



Un redémarrage contrôlé des huit conteneurs a été réalisé avec :



docker compose --env-file ..\\.env restart



Après le redémarrage, les services ont retrouvé leur état opérationnel.



\### 6.1. Persistance Kafka



Le message JSON envoyé avant le redémarrage a été récupéré avec le consommateur Kafka.



Résultat : PASS



\### 6.2. Persistance HDFS



Le fichier /week5/infra\_test/check.txt était toujours accessible.



Son contenu était inchangé :



Infrastructure Week 5 OK



Résultat : PASS



\### 6.3. Persistance PostgreSQL



La requête suivante a été exécutée après redémarrage :



SELECT \* FROM infra\_week5\_test;



Résultat obtenu :



1 | PostgreSQL | PASS



Résultat : PASS



Les trois tests confirment la conservation des données de test après redémarrage des conteneurs.



\## 7. Incidents rencontrés et solutions



\### 7.1. Problème Spark Ivy



Lors d'une première exécution de SparkPi, une erreur liée au chemin Ivy a été rencontrée :



basedir must be absolute: ?/.ivy2/local



Solution appliquée :



\--conf spark.jars.ivy=/tmp/.ivy2



Après cette correction, les traitements SparkPi ont été exécutés avec succès.



\### 7.2. Avertissements Spark



Des avertissements non bloquants ont été observés pendant l'exécution :



\- Native Hadoop library non disponible.

\- Attente temporaire de ressources Spark.

\- Exception lors de l'arrêt d'un traitement terminé.



Les jobs de validation se sont néanmoins terminés avec succès.



\### 7.3. Initialisation des services



Après le redémarrage, les services HDFS et PostgreSQL ont temporairement affiché :



health: starting



Après leur initialisation, les services concernés sont passés à :



healthy



Aucune perte des données de test n'a été constatée.



\## 8. Synthèse des résultats



| Vérification | Résultat |

|---|---|

| Validation Docker Compose | PASS |

| Démarrage des huit conteneurs | PASS |

| Healthchecks HDFS et PostgreSQL | PASS |

| Communication réseau Kafka et PostgreSQL | PASS |

| Production et consommation Kafka | PASS |

| Lecture et écriture HDFS | PASS |

| Exécution Spark locale | PASS |

| Exécution Spark distribuée | PASS |

| Enregistrement des deux Spark Workers | PASS |

| Connexion et opérations SQL PostgreSQL | PASS |

| Redémarrage contrôlé | PASS |

| Persistance Kafka | PASS |

| Persistance HDFS | PASS |

| Persistance PostgreSQL | PASS |

| Exclusion du fichier .env par Git | PASS |



\## 9. Limites et améliorations futures



Les vérifications réalisées permettent de confirmer le fonctionnement de l'infrastructure dans l'environnement de test.



Des améliorations restent possibles :



\- Ajouter des healthchecks explicites pour Kafka et Spark.

\- Améliorer les dépendances conditionnelles entre services.

\- Automatiser les tests de connectivité et de persistance.

\- Ajouter une supervision centralisée des services.

\- Compléter la validation JDBC entre Spark et PostgreSQL.



Ces améliorations permettraient de renforcer la fiabilité et l'automatisation de l'infrastructure.





\## Validation complémentaire — Healthchecks et JDBC



\### Healthchecks Docker



Des healthchecks ont été ajoutés pour Kafka, Spark Master et les deux Spark Workers.



\- Kafka : vérification des API du broker sur le port 9092.

\- Spark Master : vérification de la connexion TCP sur le port 7077.

\- Spark Workers : vérification de la présence du processus Worker.

\- PostgreSQL : contrôle existant avec `pg\_isready`.

\- HDFS : contrôles de santé fournis par les images Hadoop.



\*\*Résultat :\*\* les huit conteneurs Docker affichent le statut `healthy`.



Les dépendances des Spark Workers utilisent désormais `condition: service\_healthy` pour attendre que le Spark Master soit prêt.



\### Validation JDBC Spark vers PostgreSQL



Un script de test `streaming/test\_week5\_jdbc.py` a été exécuté avec Spark 3.5.6 et le pilote PostgreSQL JDBC 42.7.4.



\*\*Commande de validation :\*\*



```cmd

docker compose --env-file ..\\.env exec -u 0 -e HADOOP\_USER\_NAME=root spark-master spark-submit --master local\[1] --conf spark.jars.ivy=/tmp/.ivy2 --packages org.postgresql:postgresql:42.7.4 /opt/supply-chain/streaming/test\_week5\_jdbc.py

```



\*\*Résultats :\*\*



\- Connexion JDBC à PostgreSQL : PASS

\- Lecture de la table `public.infra\_week5\_test` : PASS

\- Nombre de lignes retournées : 1

\- Arrêt normal du SparkContext : PASS



\### Incident résolu — Identité Linux du conteneur Spark



L'exécution initiale du test JDBC a échoué avec une erreur `KerberosAuthException`.



Le diagnostic a révélé que l'UID 1001 du conteneur Spark Master n'était pas associé à un nom d'utilisateur Linux.



Pour le test, l'exécution de `spark-submit` avec l'utilisateur `root` (UID 0) et `HADOOP\_USER\_NAME=root` a permis de contourner le problème.



Cette solution concerne uniquement la commande de validation. Une correction permanente de l'identité du conteneur reste une amélioration possible.



\### 10. Conclusion



Les tests d'infrastructure, de connectivité, de persistance et de lecture JDBC sont validés.



Le périmètre technique de la semaine 5 pour le Membre 1 est terminé.



