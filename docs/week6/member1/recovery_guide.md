

\# Week 6 — Infrastructure Recovery Guide



\## 1. Objectif



Ce guide présente les procédures de diagnostic

et de récupération des services de l'infrastructure.



Responsable : Ijlal SELLAK — Membre 1



\## 2. Principes de récupération



En cas d'incident :



1\. Identifier le service concerné.

2\. Collecter les journaux.

3\. Vérifier les ressources disponibles.

4\. Identifier la cause probable.

5\. Appliquer une correction ciblée.

6\. Vérifier la disponibilité du service.

7\. Exécuter le Smoke Test.



Éviter les redémarrages globaux inutiles.



Coordonner toute interruption avec les membres

responsables des traitements actifs.



\## 3. Diagnostic général



Depuis la racine du repository :



```cmd

infra\\scripts\\status.bat

```



```cmd

docker compose --env-file .env -f infra\\docker-compose.yml ps -a

```



```cmd

docker compose --env-file .env -f infra\\docker-compose.yml logs --tail 100

```



```cmd

docker stats --no-stream

docker system df

```



\## 4. Incident Kafka



Consulter les journaux :



```cmd

docker logs --tail 100 kafka

```



Vérifier la disponibilité du broker :



```cmd

docker exec kafka kafka-broker-api-versions.sh --bootstrap-server kafka:9092

```



Si nécessaire, après autorisation :



```cmd

docker compose --env-file .env -f infra\\docker-compose.yml restart --timeout 60 kafka

```



```cmd

docker compose --env-file .env -f infra\\docker-compose.yml up -d --no-deps --wait --wait-timeout 300 kafka

```



Vérifier les topics et la persistance des messages.



Un topic vide ne signifie pas nécessairement

une perte liée au redémarrage.



Vérifier également les offsets et les politiques

de rétention Kafka.



\## 5. Incident PostgreSQL



Consulter les journaux :



```cmd

docker logs --tail 100 supply-chain-postgres

```



Après identification de la cause et autorisation :



```cmd

docker compose --env-file .env -f infra\\docker-compose.yml restart --timeout 60 postgres

```



```cmd

docker compose --env-file .env -f infra\\docker-compose.yml up -d --no-deps --wait --wait-timeout 300 postgres

```



Vérifier ensuite la disponibilité de la base

et les enregistrements attendus.



Ne jamais supprimer le volume postgres\_data

pour résoudre un simple problème de connexion.



\## 6. Incident Spark Worker



Vérifier l'état du cluster :



```cmd

curl.exe http://localhost:8080/json/

```



Consulter les journaux du Worker concerné :



```cmd

docker logs --tail 100 spark-worker-2

```



Relancer uniquement le Worker indisponible :



```cmd

docker compose --env-file .env -f infra\\docker-compose.yml up -d --no-deps --no-build --wait --wait-timeout 300 spark-worker-2

```



Vérifier que le nombre de Workers actifs

est revenu à deux.



Pour les traitements actifs, coordonner

la récupération avec le responsable Spark.



\## 7. Incident HDFS



Vérifier l'état du cluster :



```cmd

docker exec hdfs-namenode hdfs dfsadmin -report

```



Vérifier le mode sécurisé :



```cmd

docker exec hdfs-namenode hdfs dfsadmin -safemode get

```



Vérifier l'intégrité des données :



```cmd

docker exec hdfs-namenode hdfs fsck /

```



Contrôler :



\- Le nombre de DataNodes actifs.

\- Les blocs manquants.

\- Les blocs corrompus.

\- Les blocs sous-répliqués.



Ne pas reformater le NameNode.



Ne pas supprimer les volumes HDFS.



Ne pas désactiver de force le mode sécurisé

sans avoir identifié sa cause.



\## 8. Configuration invalide



Exécuter :



```cmd

docker compose --env-file .env -f infra\\docker-compose.yml config --quiet

```



Vérifier les variables obligatoires dans .env.



Ne pas afficher ni publier les valeurs sensibles.



Après correction, relancer la validation.



\## 9. Arrêt forcé des conteneurs



Les codes de sortie principaux sont :



| Code | Signification |

|---|---|

| 0 | Sortie normale |

| 143 | Terminaison associée à SIGTERM |

| 137 | Terminaison associée à SIGKILL |



Un code 137 ne signifie pas automatiquement

un manque de mémoire.



Vérifier le champ OOMKilled :



```cmd

docker inspect --format "{{.State.ExitCode}} {{.State.OOMKilled}}" spark-master

```



Vérifier le processus PID 1 :



```cmd

docker exec spark-master cat /proc/1/comm

```



Pour les services Hadoop et Spark corrigés,

le résultat attendu est java.



Les scripts Bash personnalisés doivent

conserver leurs fins de ligne LF.



\## 10. Récupération globale



En l'absence de traitement actif :



```cmd

infra\\scripts\\stop.bat

infra\\scripts\\start.bat

```



Les volumes persistants doivent être conservés.



Vérifier ensuite les huit services.



\## 11. Validation après récupération



```cmd

powershell -NoProfile -ExecutionPolicy Bypass -File infra\\scripts\\smoke\_test.ps1

```



Résultat attendu :



Passed: 8

Failed: 0

SMOKE TEST: PASS



En cas d'échec, identifier le contrôle concerné

avant de relancer les traitements métier.



\## 12. Reprise Spark Streaming



La récupération du Streaming doit conserver

les checkpoints et les paramètres du pipeline.



La procédure doit être coordonnée avec

le responsable Spark Streaming.



Les identifiants des événements doivent être

comparés avant et après récupération afin

de détecter les pertes et les doublons.



Ce scénario reste à valider collectivement.



\## 13. Conservation des preuves



Pour chaque incident, conserver :



\- Date et heure.

\- Service concerné.

\- Symptômes.

\- Journaux pertinents.

\- Commandes exécutées.

\- Durée de récupération.

\- Résultat du Smoke Test.

\- Limites constatées.



Les journaux doivent être vérifiés afin

d'exclure les informations sensibles avant

publication sur GitHub.



