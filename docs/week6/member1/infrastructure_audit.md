# Week 6 — Infrastructure Audit

## 1. Identification

- **Projet :** Global Supply Chain Disruption Predictor
- **Responsable :** Ijlal SELLAK
- **Rôle :** Membre 1 — Infrastructure & Orchestration
- **Date :** 28 novembre 2026
- **Branche :** `feature/member1-week6`
- **Version cible :** v0.9

---

## 2. Objectif de l'audit

L'audit vise à analyser l'état de l'infrastructure existante avant les travaux de consolidation de la semaine 6.

La démarche repose sur la réutilisation des composants développés pendant les semaines précédentes, sans reconstruction complète du projet ni suppression des données persistantes.

## 3. Audit du repository Git

La branche de travail a été créée à partir de la branche `main` actualisée.

**Commit de référence :** `426d455`.

Les vérifications suivantes ont été réalisées :

- Synchronisation avec `origin/main`.
- Vérification des branches distantes.
- Analyse de l'historique des commits.
- Inventaire des fichiers d'infrastructure.
- Vérification de la configuration Docker Compose.
- Protection des variables sensibles.

La branche `feature/member1-week6` permet d'isoler les modifications du Membre 1.

## 4. Environnement technique

| Composant | Configuration |
|---|---|
| Système hôte | Windows |
| Processeur | Intel Core i5-8265U |
| RAM physique | Environ 8 Go |
| Mémoire disponible pour Docker | 7.646 GiB |
| Docker Compose | v5.5.1 |
| Hadoop | 3.2.1 |
| Spark | 3.5.6 |
| Kafka | 3.6 |
| PostgreSQL | 16 |

Les informations détaillées sur Docker sont conservées dans les fichiers de preuves.

## 5. Inventaire des services

L'infrastructure comprend huit conteneurs :

- HDFS NameNode.
- HDFS DataNode 1.
- HDFS DataNode 2.
- Kafka Broker.
- Spark Master.
- Spark Worker 1.
- Spark Worker 2.
- PostgreSQL.

Les huit services étaient opérationnels au moment de l'audit initial.

## 6. Audit des ressources

La consommation mémoire initiale de l'infrastructure était d'environ 2 GiB, soit approximativement 26 % de la mémoire disponible pour Docker.

Une collecte automatisée a ensuite été réalisée sur trois échantillons pour chacun des huit services.

| Indicateur | Résultat |
|---|---|
| Conteneurs supervisés | 8 |
| Nombre d'échantillons par service | 3 |
| Nombre de mesures | 24 |
| Intervalle configuré | 10 secondes |
| Mémoire moyenne totale | Environ 1.94 GiB |
| Spark Workers actifs | 2 |
| Capacité Spark | 2 cores |
| Mémoire Spark | 2048 MiB |

Ces mesures correspondent à une infrastructure principalement au repos. Elles ne constituent pas un benchmark sous charge.

## 7. Audit du stockage Docker

| Ressource | Taille observée |
|---|---|
| Images Docker | 29.92 GB |
| Volumes locaux | 1.217 GB |
| Build cache | 4.13 GB |

L'espace disque disponible sur la machine étant limité, les opérations de reconstruction et de nettoyage destructif ont été évitées.

Les volumes persistants ont été conservés.

## 8. Problèmes identifiés

### 8.1. Automatisation insuffisante

L'infrastructure ne disposait pas initialement de scripts centralisés pour le démarrage, l'arrêt, la supervision et la résilience.

**Solution :** développement de sept scripts d'administration et de validation.

### 8.2. Healthchecks Spark Worker

Le contrôle initial pouvait identifier une commande contenant le nom de la classe Worker sans garantir la présence du processus Java réel.

**Solution :** vérification du processus JVM exécutant effectivement la classe Spark Worker.

### 8.3. Arrêts forcés

Six conteneurs Hadoop et Spark présentaient un code de sortie `137` lors de l'arrêt global.

L'analyse des processus a identifié des scripts Bash intermédiaires entre Docker et les JVM.

**Solution :** utilisation de `exec` dans les scripts de lancement afin que les processus Java deviennent directement PID 1.

### 8.4. Reproductibilité

Le démarrage nécessitait plusieurs commandes et une image Spark personnalisée.

**Solution :** création de `setup.bat`, centralisation des vérifications et préparation automatique de l'image lorsqu'elle est absente.

### 8.5. Protection des fichiers

Les fichiers de configuration sensibles et les sauvegardes locales doivent rester hors de Git.

**Solution :** vérification du fichier `.gitignore` et ajout de règles LF pour les scripts Bash dans `.gitattributes`.

## 9. Résultats après consolidation

| Contrôle | Résultat |
|---|---|
| Configuration Docker Compose | PASS |
| Services disponibles | 8/8 |
| Smoke Test V2 | 8/8 PASS |
| Résilience automatisée | 5/5 PASS |
| Arrêts forcés lors du test final | 0 |
| OOMKilled | 0 |
| Intégrité HDFS | HEALTHY |
| Persistance Kafka | PASS |
| Persistance PostgreSQL | PASS |

## 10. Preuves expérimentales

Les résultats et les preuves expérimentales sont disponibles dans les fichiers suivants :

### Audit Git et environnement

- [État du repository Git](results/git_status.txt)
- [Historique des commits](results/git_history.txt)
- [Version Docker](results/docker_version.txt)
- [Version Docker Compose](results/compose_version.txt)

### État initial de l'infrastructure

- [État initial des services](results/baseline_services.txt)
- [Consommation initiale des ressources](results/baseline_resources.txt)
- [Utilisation du stockage Docker](results/baseline_disk.txt)

### Correction des arrêts forcés

- [Codes de sortie avant correction](results/graceful_stop_exit_codes.txt)
- [Codes de sortie après correction](results/graceful_fix_exit_codes.txt)
- [Validation des processus Java PID 1](results/java_pid1_final.txt)

### Monitoring et résilience

- [Campagne de monitoring](results/monitoring/20261128_124630/)
- [Campagne de résilience automatisée](results/resilience/20261128_141446/)

## 11. Limites

L'audit et les tests ont été réalisés sur l'environnement local du Membre 1.

Les éléments suivants restent à valider :

- La reproductibilité depuis une nouvelle machine.
- Les tests de performance sous charge.
- La récupération du streaming avec checkpoints.

Les résultats obtenus concernent une infrastructure locale dans des conditions expérimentales contrôlées.

## 12. Conclusion

L'audit a permis d'identifier les principales faiblesses de l'infrastructure existante.

Les corrections apportées améliorent son automatisation, son observabilité, sa résilience et sa maintenabilité, tout en préservant les composants et les données des semaines précédentes.

---

**Ijlal SELLAK**  
Membre 1 — Infrastructure & Orchestration  
Global Supply Chain Disruption Predictor — 2026
