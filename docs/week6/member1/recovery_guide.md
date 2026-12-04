# Week 6 — Infrastructure Recovery Guide

## 1. Objectif

Ce guide présente les procédures de diagnostic et de récupération des services de l'infrastructure du projet Global Supply Chain Disruption Predictor.

**Responsable :** Ijlal SELLAK — Membre 1  
**Rôle :** Infrastructure & Orchestration  
**Date :** 28 novembre 2026  
**Version cible :** v0.9

---

## 2. Principes de récupération

En cas d'incident, suivre les étapes suivantes :

1. Identifier le service concerné.
2. Collecter les journaux.
3. Vérifier les ressources disponibles.
4. Identifier la cause probable.
5. Appliquer une correction ciblée.
6. Vérifier la disponibilité du service.
7. Exécuter le Smoke Test.

Éviter les redémarrages globaux inutiles et privilégier les interventions ciblées.

Toute interruption doit être coordonnée avec les membres responsables des traitements actifs.

## 3. Diagnostic général

Toutes les commandes suivantes doivent être exécutées depuis la racine du repository.

### 3.1. Consultation de l'état de l'infrastructure

```cmd
infra\scripts\status.bat
```

### 3.2. Vérification de l'état des conteneurs

```cmd
docker compose --env-file .env -f infra\docker-compose.yml ps -a
```

### 3.3. Consultation des journaux

```cmd
docker compose --env-file .env -f infra\docker-compose.yml logs --tail 100
```

### 3.4. Vérification des ressources

```cmd
docker stats --no-stream
docker system df
```

Ces commandes permettent d'identifier les problèmes de disponibilité, de consommation mémoire, d'utilisation CPU et de stockage.

## 4. Incident Kafka

### 4.1. Consultation des journaux

```cmd
docker logs --tail 100 kafka
```

### 4.2. Vérification de la disponibilité du broker

```cmd
docker exec kafka kafka-broker-api-versions.sh --bootstrap-server kafka:9092
```

### 4.3. Redémarrage du service

Si nécessaire, après identification de la cause et autorisation :

```cmd
docker compose --env-file .env -f infra\docker-compose.yml restart --timeout 60 kafka
```

Attendre la disponibilité du service :

```cmd
docker compose --env-file .env -f infra\docker-compose.yml up -d --no-deps --wait --wait-timeout 300 kafka
```

### 4.4. Validation après récupération

Vérifier les topics et la persistance des messages.

Un topic vide ne signifie pas nécessairement une perte liée au redémarrage.

Vérifier également :

- Les offsets Kafka.
- Les politiques de rétention.
- La disponibilité du broker.
- La présence des messages attendus.

## 5. Incident PostgreSQL

### 5.1. Consultation des journaux

```cmd
docker logs --tail 100 supply-chain-postgres
```

### 5.2. Redémarrage du service

Après identification de la cause et autorisation :

```cmd
docker compose --env-file .env -f infra\docker-compose.yml restart --timeout 60 postgres
```

Attendre la disponibilité du service :

```cmd
docker compose --env-file .env -f infra\docker-compose.yml up -d --no-deps --wait --wait-timeout 300 postgres
```

### 5.3. Validation après récupération

Vérifier :

- La disponibilité de la base de données.
- La connectivité avec les autres services.
- La présence des enregistrements attendus.

**Attention :** ne jamais supprimer le volume `postgres_data` pour résoudre un simple problème de connexion.

## 6. Incident Spark Worker

### 6.1. Vérification de l'état du cluster

```cmd
curl.exe http://localhost:8080/json/
```

### 6.2. Consultation des journaux

Exemple pour le deuxième Spark Worker :

```cmd
docker logs --tail 100 spark-worker-2
```

### 6.3. Récupération du Worker

Relancer uniquement le Worker indisponible :

```cmd
docker compose --env-file .env -f infra\docker-compose.yml up -d --no-deps --no-build --wait --wait-timeout 300 spark-worker-2
```

### 6.4. Validation après récupération

Vérifier que le cluster a retrouvé sa capacité initiale.

| Indicateur | Valeur attendue |
|---|---|
| État du Spark Master | ALIVE |
| Workers actifs | 2 |
| Cores disponibles | 2 |
| Mémoire totale | 2048 MiB |

Pour les traitements actifs, coordonner la récupération avec le responsable Spark.

## 7. Incident HDFS

### 7.1. Vérification de l'état du cluster

```cmd
docker exec hdfs-namenode hdfs dfsadmin -report
```

### 7.2. Vérification du mode sécurisé

```cmd
docker exec hdfs-namenode hdfs dfsadmin -safemode get
```

### 7.3. Vérification de l'intégrité des données

```cmd
docker exec hdfs-namenode hdfs fsck /
```

### 7.4. Indicateurs à contrôler

| Indicateur | Valeur attendue |
|---|---|
| État HDFS | HEALTHY |
| DataNodes actifs | 2 |
| Blocs manquants | 0 |
| Blocs corrompus | 0 |
| Blocs sous-répliqués | 0 |
| Mode sécurisé | OFF en fonctionnement normal |

### 7.5. Précautions

- Ne pas reformater le NameNode.
- Ne pas supprimer les volumes HDFS.
- Ne pas désactiver de force le mode sécurisé sans avoir identifié sa cause.
- Préserver les fichiers et les métadonnées existants.

## 8. Configuration invalide

### 8.1. Validation de Docker Compose

```cmd
docker compose --env-file .env -f infra\docker-compose.yml config --quiet
```

### 8.2. Vérification des variables d'environnement

Vérifier la présence des variables obligatoires dans le fichier `.env` :

- `POSTGRES_USER`
- `POSTGRES_PASSWORD`
- `POSTGRES_DB`

Ne pas afficher ni publier les valeurs sensibles.

Après correction, relancer la validation de la configuration.

## 9. Arrêt forcé des conteneurs

### 9.1. Interprétation des codes de sortie

| Code | Signification |
|---|---|
| 0 | Sortie normale |
| 143 | Terminaison associée à SIGTERM |
| 137 | Terminaison associée à SIGKILL |

Un code `137` ne signifie pas automatiquement un manque de mémoire.

### 9.2. Vérification du champ OOMKilled

```cmd
docker inspect --format "{{.State.ExitCode}} {{.State.OOMKilled}}" spark-master
```

Cette commande permet de vérifier le dernier code de sortie du conteneur et de déterminer si son arrêt a été associé à un manque de mémoire.

### 9.3. Vérification du processus PID 1

```cmd
docker exec spark-master cat /proc/1/comm
```

Pour les services Hadoop et Spark corrigés pendant la semaine 6, le résultat attendu est :

```text
java
```

Les scripts Bash personnalisés doivent conserver leurs fins de ligne LF.

### 9.4. Résultats observés pendant la semaine 6

| Indicateur | Avant correction | Après correction |
|---|---|---|
| Conteneurs avec code 137 | 6 | 0 |
| Conteneurs avec code 143 | 1 | 7 |
| Conteneurs avec code 0 | 1 | 1 |
| OOMKilled | 0 | 0 |

![Comparaison des codes de sortie](figures/05_shutdown_comparison.png)

*Figure 1 — Comparaison des codes de sortie avant et après correction.*

## 10. Récupération globale

La récupération globale doit être utilisée uniquement lorsque les interventions ciblées ne suffisent pas.

En l'absence de traitement actif et après coordination avec les autres membres :

```cmd
infra\scripts\stop.bat
infra\scripts\start.bat
```

Les volumes persistants doivent être conservés.

**Attention :** ne jamais exécuter `docker compose down -v` sans sauvegarde préalable et autorisation explicite.

### 10.1. Vérification après redémarrage

```cmd
infra\scripts\status.bat
```

Vérifier que les huit services sont disponibles.

### 10.2. Durées de récupération observées

| Indicateur | Résultat expérimental |
|---|---|
| Arrêt automatisé | 14.29 secondes |
| Redémarrage automatisé | 132.47 secondes |
| Scénario de récupération complet | 179.49 secondes |

Ces durées correspondent à la campagne expérimentale du 28 novembre 2026. Elles ne constituent pas des garanties de temps de récupération.

## 11. Validation après récupération

Exécuter le Smoke Test V2 :

```cmd
powershell -NoProfile -ExecutionPolicy Bypass -File infra\scripts\smoke_test.ps1
```

Résultat attendu :

```text
Passed: 8
Failed: 0
SMOKE TEST: PASS
```

En cas d'échec, identifier le contrôle concerné avant de relancer les traitements métier.

![Synthèse de validation](figures/07_validation_summary.png)

*Figure 2 — Résultats des contrôles fonctionnels et des scénarios de résilience.*

## 12. Reprise Spark Streaming

La récupération du Streaming doit conserver les checkpoints et les paramètres du pipeline.

La procédure doit être coordonnée avec le responsable Spark Streaming.

Les vérifications suivantes devront être réalisées :

1. Identifier le checkpoint utilisé par le traitement.
2. Préserver les données et les paramètres du pipeline.
3. Redémarrer le traitement avec le même checkpoint compatible.
4. Vérifier la reprise de la consommation des événements.
5. Comparer les identifiants des événements avant et après récupération.
6. Identifier les éventuelles pertes et les doublons.
7. Vérifier la cohérence des résultats persistés.

**Statut du scénario R06 : Pending.**

Ce scénario reste à valider collectivement avec le responsable Spark Streaming.

## 13. Conservation des preuves

Pour chaque incident, conserver les informations suivantes :

| Information | Description |
|---|---|
| Date et heure | Moment de détection de l'incident |
| Service concerné | Composant affecté |
| Symptômes | Description du problème |
| Journaux | Messages et erreurs pertinents |
| Commandes exécutées | Opérations de diagnostic et de récupération |
| Durée de récupération | Temps nécessaire au rétablissement |
| Smoke Test | Résultat de la validation fonctionnelle |
| Limites | Problèmes restant à résoudre |

Les journaux doivent être vérifiés afin d'exclure les informations sensibles avant publication sur GitHub.

## 14. Preuves expérimentales

Les résultats des campagnes de validation sont disponibles dans les fichiers suivants :

- [Résultats des tests de résilience](results/resilience/20261128_141446/resilience_results.csv)
- [Codes de sortie après correction](results/resilience/20261128_141446/shutdown_exit_codes.csv)
- [Durée d'arrêt](results/resilience/20261128_141446/shutdown_duration.txt)
- [Durée de redémarrage](results/resilience/20261128_141446/startup_duration.txt)
- [Contrôle d'intégrité HDFS](results/hdfs_integrity_check.txt)
- [Résultats du Smoke Test V2](results/smoke_test_v2_results.csv)
- [Campagne de monitoring](results/monitoring/20261128_124630/)

## 15. Documentation associée

- [Présentation du livrable Week 6](README.md)
- [Audit de l'infrastructure](infrastructure_audit.md)
- [Matrice des services](service_matrix.md)
- [Guide de déploiement](deployment_guide.md)
- [Rapport de résilience](resilience_report.md)
- [Rapport final](final_report.md)

## 16. Conclusion

Ce guide centralise les procédures de diagnostic et de récupération des différents services de l'infrastructure.

Les mécanismes de récupération validés pendant la semaine 6 permettent de restaurer les services et de préserver les données de test après des interruptions contrôlées.

Les cinq scénarios automatisés de résilience et les huit contrôles fonctionnels ont été réussis.

La récupération des traitements Streaming actifs et la validation collective du pipeline restent à réaliser.

---

**Ijlal SELLAK**  
Membre 1 — Infrastructure & Orchestration  
Global Supply Chain Disruption Predictor — 2026
