# Week 6 — Infrastructure Resilience Report

## 1. Objectif

Ce rapport présente les résultats expérimentaux des tests de résilience réalisés sur l'infrastructure du projet Global Supply Chain Disruption Predictor.

**Responsable :** Ijlal SELLAK — Membre 1  
**Rôle :** Infrastructure & Orchestration  
**Date des expériences :** 28 novembre 2026  
**Branche :** `feature/member1-week6`  
**Version cible :** v0.9

L'objectif consiste à vérifier la récupération des services et la conservation des données de test après différentes interruptions.

---

## 2. Méthodologie

Les tests ont été réalisés en deux phases :

- Validation manuelle des scénarios de résilience.
- Reproduction automatisée avec le script `resilience_test.ps1`.

Les données utilisées sont isolées des données métier grâce à des identifiants uniques.

Aucun traitement Spark actif n'était présent lors des tests d'interruption.

Cette démarche permet de vérifier la récupération des composants de manière contrôlée, sans perturber les traitements métier.

## 3. Résultats des scénarios

| ID | Scénario | Durée | Statut |
|---|---|---:|---|
| R01 | Persistance Kafka | 57.73 s | PASS |
| R02 | Persistance PostgreSQL | 19.33 s | PASS |
| R03 | Récupération Spark Worker | 25.18 s | PASS |
| R04 | Arrêt et récupération globale | 179.49 s | PASS |
| R05 | Configuration invalide | 0.75 s | PASS |

**Durée cumulée des cinq scénarios :** 282.48 secondes.

**Taux de réussite des scénarios exécutés :** 100 %.

![Durée des scénarios](figures/04_resilience_duration.png)

*Figure 1 — Durées d'exécution des cinq scénarios automatisés de résilience.*

## 4. R01 — Persistance Kafka

### 4.1. Objectif

Vérifier que les messages stockés dans Kafka sont conservés après le redémarrage du broker.

### 4.2. Protocole

1. Création d'un topic de test isolé.
2. Production d'un message unique.
3. Lecture du message avant redémarrage.
4. Redémarrage du broker Kafka.
5. Attente de la validation du healthcheck.
6. Nouvelle lecture du message.
7. Comparaison des résultats avant et après redémarrage.

### 4.3. Résultats

| Indicateur | Résultat |
|---|---|
| Message produit | 1 |
| Message retrouvé avant redémarrage | 1 |
| Message retrouvé après redémarrage | 1 |
| Différences détectées | 0 |
| Durée du scénario | 57.73 s |
| Statut | PASS |

Le message produit avant le redémarrage a été retrouvé après la récupération du broker.

La comparaison des fichiers avant et après redémarrage n'a détecté aucune différence.

### 4.4. Preuves expérimentales

- [Message avant redémarrage](results/resilience/20261128_141446/kafka_before.txt)
- [Message après redémarrage](results/resilience/20261128_141446/kafka_after.txt)

## 5. R02 — Persistance PostgreSQL

### 5.1. Objectif

Vérifier que les enregistrements stockés dans PostgreSQL sont conservés après le redémarrage du service.

### 5.2. Protocole

1. Création d'une table de test.
2. Insertion d'un enregistrement avec un identifiant unique.
3. Lecture de l'enregistrement.
4. Redémarrage de PostgreSQL.
5. Vérification de sa disponibilité.
6. Nouvelle lecture de l'enregistrement.
7. Comparaison des résultats.

### 5.3. Résultats

| Indicateur | Résultat |
|---|---|
| Enregistrement inséré | 1 |
| Enregistrement retrouvé avant redémarrage | 1 |
| Enregistrement retrouvé après redémarrage | 1 |
| Différences détectées | 0 |
| Durée du scénario | 19.33 s |
| Statut | PASS |

L'enregistrement a été conservé après redémarrage.

La comparaison des fichiers avant et après redémarrage n'a détecté aucune différence.

### 5.4. Preuves expérimentales

- [Enregistrement avant redémarrage](results/resilience/20261128_141446/postgres_before.txt)
- [Enregistrement après redémarrage](results/resilience/20261128_141446/postgres_after.txt)

## 6. R03 — Récupération Spark Worker

### 6.1. Objectif

Vérifier la capacité du cluster Spark à retrouver son état initial après l'interruption d'un Worker.

### 6.2. Protocole

1. Vérification de l'état initial du cluster Spark.
2. Arrêt du deuxième Spark Worker.
3. Vérification de la capacité restante du cluster.
4. Redémarrage du Worker indisponible.
5. Vérification de son enregistrement auprès du Spark Master.
6. Comparaison de l'état initial et de l'état final.

### 6.3. Résultats

| État | Workers actifs | Cores | Mémoire |
|---|---:|---:|---:|
| Avant interruption | 2 | 2 | 2048 MiB |
| Pendant interruption | 1 | 1 | 1024 MiB |
| Après récupération | 2 | 2 | 2048 MiB |

Le Spark Master est resté disponible pendant l'interruption du deuxième Worker.

La capacité initiale du cluster a été entièrement restaurée.

**Durée du scénario :** 25.18 secondes.

**Statut :** PASS.

Cette expérience valide la récupération de la capacité du cluster, et non la continuité d'un traitement Spark actif.

### 6.4. Preuves expérimentales

- [État avant interruption](results/resilience/20261128_141446/spark_before.json)
- [État pendant interruption](results/resilience/20261128_141446/spark_during.json)
- [État après récupération](results/resilience/20261128_141446/spark_after.json)

## 7. R04 — Arrêt contrôlé et récupération globale

### 7.1. Objectif

Vérifier la capacité de l'ensemble de l'infrastructure à s'arrêter et à redémarrer tout en conservant les données de test stockées dans les volumes persistants.

### 7.2. Problème initial

Lors du test manuel précédant la correction, six conteneurs Hadoop et Spark présentaient un code de sortie `137`.

Les inspections ont identifié des processus Bash intermédiaires dans la chaîne de lancement des processus Java.

Cette structure pouvait empêcher la transmission correcte des signaux d'arrêt aux JVM.

### 7.3. Correction apportée

Les scripts de lancement ont été adaptés pour utiliser la commande `exec`.

Les JVM des trois services HDFS et des trois services Spark sont ainsi devenues PID 1.

Cette correction permet aux JVM de recevoir directement les signaux d'arrêt de Docker.

Les scripts concernés sont :

- `namenode-run.sh`
- `datanode-run.sh`
- `start-master.sh`
- `start-worker.sh`
- `spark-daemon.sh`

Les scripts personnalisés sont intégrés aux conteneurs par des montages Docker en lecture seule.

### 7.4. Comparaison des codes de sortie

| Code de sortie | Avant correction | Après correction |
|---|---:|---:|
| 137 — SIGKILL | 6 | 0 |
| 143 — SIGTERM | 1 | 7 |
| 0 — Sortie normale | 1 | 1 |
| Total | 8 | 8 |

Aucun conteneur n'a été identifié comme OOMKilled lors du test final.

Les arrêts forcés observés avant correction n'ont pas été reproduits lors de la campagne automatisée finale.

![Comparaison des arrêts](figures/05_shutdown_comparison.png)

*Figure 2 — Comparaison des codes de sortie avant et après correction des scripts de lancement.*

### 7.5. Mesures temporelles

| Indicateur | Durée |
|---|---:|
| Arrêt automatisé | 14.29 s |
| Redémarrage automatisé | 132.47 s |
| Scénario R04 complet | 179.49 s |

La durée du scénario complet inclut également les vérifications de disponibilité et de persistance des données.

### 7.6. Évolution des durées de démarrage

| Exécution | Durée |
|---|---:|
| Avant correction | 212.49 s |
| Après correction — test manuel | 165.39 s |
| Après correction — test automatisé | 132.47 s |

La réduction observée entre la première et la dernière mesure est de 37.66 %.

![Comparaison des démarrages](figures/06_startup_comparison.png)

*Figure 3 — Comparaison des durées de démarrage observées pendant les différentes expériences.*

Ces mesures proviennent d'exécutions distinctes.

Elles ne constituent pas un benchmark contrôlé et ne permettent pas d'attribuer toute la réduction à la correction des scripts.

### 7.7. Persistance après redémarrage global

| Contrôle | Résultat |
|---|---|
| Message Kafka retrouvé | PASS |
| Enregistrement PostgreSQL retrouvé | PASS |
| Fichier HDFS retrouvé | PASS |
| DataNodes disponibles | 2/2 |
| Spark Workers disponibles | 2/2 |
| Conteneurs opérationnels | 8/8 |
| Arrêts forcés | 0 |
| OOMKilled | 0 |

Les données de test ont été conservées après l'arrêt et le redémarrage de l'ensemble de l'infrastructure.

**Statut du scénario R04 :** PASS.

### 7.8. Preuves expérimentales

- [Codes de sortie avant correction](results/graceful_stop_exit_codes.txt)
- [Validation des processus Java PID 1](results/java_pid1_final.txt)
- [Codes de sortie du test automatisé](results/resilience/20261128_141446/shutdown_exit_codes.csv)
- [Durée d'arrêt](results/resilience/20261128_141446/shutdown_duration.txt)
- [Durée de redémarrage](results/resilience/20261128_141446/startup_duration.txt)
- [Message Kafka après redémarrage global](results/resilience/20261128_141446/kafka_after_full_restart.txt)
- [Enregistrement PostgreSQL après redémarrage global](results/resilience/20261128_141446/postgres_after_full_restart.txt)

## 8. R05 — Configuration invalide

### 8.1. Objectif

Vérifier que Docker Compose détecte et rejette une configuration d'environnement incomplète avant le démarrage des services.

### 8.2. Protocole

1. Création d'un fichier d'environnement temporaire vide.
2. Retrait temporaire des variables PostgreSQL obligatoires du processus de test.
3. Exécution de la validation Docker Compose.
4. Vérification du rejet de la configuration invalide.
5. Restauration des variables initiales.
6. Validation de la configuration réelle.

### 8.3. Résultats

| Contrôle | Résultat |
|---|---|
| Configuration invalide détectée | PASS |
| Configuration invalide rejetée | PASS |
| Variables initiales restaurées | PASS |
| Configuration réelle validée | PASS |
| Durée du scénario | 0.75 s |
| Statut | PASS |

Docker Compose a correctement rejeté la configuration ne contenant pas les variables PostgreSQL obligatoires.

La configuration réelle a ensuite été validée avec succès.

### 8.4. Preuve expérimentale

- [Résultat du test de configuration invalide](results/resilience/20261128_141446/invalid_configuration.txt)

## 9. Intégrité HDFS

Le contrôle HDFS réalisé après le redémarrage manuel final a donné les résultats suivants :

| Indicateur | Résultat |
|---|---|
| État HDFS | HEALTHY |
| DataNodes actifs | 2 |
| Facteur moyen de réplication | 2 |
| Blocs examinés | 6 |
| Blocs manquants | 0 |
| Blocs corrompus | 0 |
| Blocs sous-répliqués | 0 |

Ces résultats confirment l'intégrité des données HDFS présentes au moment du contrôle.

Les fichiers de test existants ont également été retrouvés après redémarrage.

**Preuve expérimentale :**

- [Rapport d'intégrité HDFS](results/hdfs_integrity_check.txt)

## 10. Validation finale

Après les cinq scénarios automatisés de résilience, le Smoke Test V2 a été exécuté afin de vérifier l'état fonctionnel de l'infrastructure.

### 10.1. Résultats du Smoke Test

| Contrôle | Statut |
|---|---|
| Configuration Docker Compose | PASS |
| Disponibilité des huit conteneurs | PASS |
| Disponibilité des deux DataNodes | PASS |
| Écriture et lecture HDFS | PASS |
| Disponibilité Kafka | PASS |
| Disponibilité des deux Spark Workers | PASS |
| Requête PostgreSQL | PASS |
| Connectivité interne | PASS |

### 10.2. Synthèse générale

| Catégorie | Réussis | Échoués | Taux de réussite |
|---|---:|---:|---:|
| Smoke Test V2 | 8 | 0 | 100 % |
| Résilience automatisée | 5 | 0 | 100 % |
| Total | 13 | 0 | 100 % |

![Synthèse de validation](figures/07_validation_summary.png)

*Figure 4 — Synthèse des contrôles fonctionnels et des scénarios de résilience exécutés.*

L'ensemble des contrôles et scénarios exécutés a été réussi.

Ce taux de réussite ne couvre pas les scénarios collectifs restant à valider.

## 11. Reproduction des expériences

Le script de résilience est disponible dans le dossier `infra/scripts/`.

Depuis la racine du repository, la campagne peut être exécutée avec la commande suivante :

    powershell -NoProfile -ExecutionPolicy Bypass -File infra\scripts\resilience_test.ps1 -AllowDisruption

Cette commande déclenche des interruptions contrôlées de plusieurs services.

Avant son exécution :

- Vérifier l'absence de traitements actifs.
- Informer les autres membres du projet.
- Vérifier la disponibilité des huit services.
- Préserver les volumes persistants.
- Confirmer explicitement l'autorisation d'interruption.

Après exécution, les résultats sont enregistrés dans un dossier horodaté sous `docs/week6/member1/results/resilience/`.

## 12. Preuves expérimentales

La campagne automatisée du 28 novembre 2026 est disponible dans le dossier suivant :

[Campagne de résilience automatisée](results/resilience/20261128_141446/)

| Fichier | Description |
|---|---|
| [resilience_results.csv](results/resilience/20261128_141446/resilience_results.csv) | Résultats des cinq scénarios |
| [shutdown_exit_codes.csv](results/resilience/20261128_141446/shutdown_exit_codes.csv) | Codes de sortie des conteneurs |
| [shutdown_duration.txt](results/resilience/20261128_141446/shutdown_duration.txt) | Durée d'arrêt |
| [startup_duration.txt](results/resilience/20261128_141446/startup_duration.txt) | Durée de redémarrage |
| [kafka_before.txt](results/resilience/20261128_141446/kafka_before.txt) | Message Kafka avant interruption |
| [kafka_after.txt](results/resilience/20261128_141446/kafka_after.txt) | Message Kafka après récupération |
| [postgres_before.txt](results/resilience/20261128_141446/postgres_before.txt) | Enregistrement PostgreSQL avant interruption |
| [postgres_after.txt](results/resilience/20261128_141446/postgres_after.txt) | Enregistrement PostgreSQL après récupération |
| [spark_before.json](results/resilience/20261128_141446/spark_before.json) | État initial du cluster Spark |
| [spark_during.json](results/resilience/20261128_141446/spark_during.json) | État du cluster pendant interruption |
| [spark_after.json](results/resilience/20261128_141446/spark_after.json) | État du cluster après récupération |
| [invalid_configuration.txt](results/resilience/20261128_141446/invalid_configuration.txt) | Validation de la détection des configurations invalides |
| [smoke_test_v2_results.csv](results/smoke_test_v2_results.csv) | Résultats du Smoke Test V2 |

## 13. Limites expérimentales

Les tests démontrent la conservation des données de test et la récupération de l'infrastructure dans un environnement local au repos.

Ils ne démontrent pas :

- L'absence de perte sur toutes les données métier.
- La haute disponibilité d'un cluster Kafka distribué.
- La continuité d'un traitement Spark actif.
- La reprise Streaming à partir des checkpoints.
- La résilience sous forte charge.
- La reproductibilité sur une nouvelle machine.

L'architecture actuelle repose notamment sur un broker Kafka unique et un NameNode unique. Ces composants constituent des points de défaillance potentiels.

### 13.1. Scénario restant à valider

| ID | Scénario | Statut |
|---|---|---|
| R06 | Reprise Spark Streaming avec checkpoints | Pending |

Le scénario R06 doit être validé collectivement avec le responsable Spark Streaming.

La validation devra notamment vérifier la reprise du traitement, la conservation des checkpoints et l'identification des éventuelles pertes ou duplications d'événements.

## 14. Documentation associée

- [Présentation du livrable Week 6](README.md)
- [Audit de l'infrastructure](infrastructure_audit.md)
- [Matrice des services](service_matrix.md)
- [Guide de déploiement](deployment_guide.md)
- [Guide de récupération](recovery_guide.md)
- [Rapport final](final_report.md)

## 15. Conclusion

Les cinq scénarios automatisés de résilience ont été réussis.

Les arrêts forcés observés avant correction n'ont pas été reproduits lors du test final.

Les expériences ont confirmé la conservation des données de test Kafka, PostgreSQL et HDFS après des interruptions contrôlées.

La capacité initiale du cluster Spark a également été restaurée après l'interruption d'un Worker.

Le Smoke Test V2 final a confirmé la disponibilité fonctionnelle des huit services de l'infrastructure.

Les résultats démontrent une amélioration de la maîtrise opérationnelle, de la maintenabilité et de la récupération de l'infrastructure locale.

L'infrastructure constitue désormais une base opérationnelle pour l'intégration collective de la version candidate v0.9, sous réserve des validations complémentaires identifiées.

---

**Ijlal SELLAK**  
Membre 1 — Infrastructure & Orchestration  
Global Supply Chain Disruption Predictor — 2026
