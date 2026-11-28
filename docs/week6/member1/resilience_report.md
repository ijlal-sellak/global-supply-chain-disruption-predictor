

\# Week 6 — Infrastructure Resilience Report



\## 1. Objectif



Ce rapport présente les résultats expérimentaux

des tests de résilience réalisés sur l'infrastructure

du Global Supply Chain Disruption Predictor.



Responsable : Ijlal SELLAK — Membre 1

Date des expériences : 28 novembre 2026



L'objectif consiste à vérifier la récupération

des services et la conservation des données

de test après différentes interruptions.



\## 2. Méthodologie



Les tests ont été réalisés en deux phases :



\- Validation manuelle des scénarios.

\- Reproduction automatisée avec resilience\_test.ps1.



Les données utilisées sont isolées des données

métier grâce à des identifiants uniques.



Aucun traitement Spark actif n'était présent

lors des tests d'interruption.



\## 3. Résultats des scénarios



| ID | Scénario | Durée | Statut |

|---|---|---|---|

| R01 | Persistance Kafka | 57.73 s | PASS |

| R02 | Persistance PostgreSQL | 19.33 s | PASS |

| R03 | Récupération Spark Worker | 25.18 s | PASS |

| R04 | Arrêt et récupération globale | 179.49 s | PASS |

| R05 | Configuration invalide | 0.75 s | PASS |



Durée cumulée des cinq scénarios : 282.48 secondes.



!\[Durée des scénarios](figures/04\_resilience\_duration.png)



\## 4. R01 — Persistance Kafka



\### Protocole



1\. Création d'un topic de test isolé.

2\. Production d'un message unique.

3\. Lecture avant redémarrage.

4\. Redémarrage du broker Kafka.

5\. Attente du healthcheck.

6\. Nouvelle lecture du message.

7\. Comparaison des résultats.



\### Résultat



Le message produit avant le redémarrage

a été retrouvé après la récupération du broker.



La comparaison des fichiers avant et après

n'a détecté aucune différence.



Statut : PASS.



\## 5. R02 — Persistance PostgreSQL



\### Protocole



1\. Création d'une table de test.

2\. Insertion d'un identifiant unique.

3\. Lecture de l'enregistrement.

4\. Redémarrage de PostgreSQL.

5\. Vérification de sa disponibilité.

6\. Nouvelle lecture de l'enregistrement.



\### Résultat



L'enregistrement a été conservé après redémarrage.



La comparaison des fichiers avant et après

n'a détecté aucune différence.



Statut : PASS.



\## 6. R03 — Récupération Spark Worker



| État | Workers actifs | Cores | Mémoire |

|---|---|---|---|

| Avant interruption | 2 | 2 | 2048 MiB |

| Pendant interruption | 1 | 1 | 1024 MiB |

| Après récupération | 2 | 2 | 2048 MiB |



Le Spark Master est resté disponible pendant

l'interruption du deuxième Worker.



La capacité initiale du cluster a été restaurée.



Statut : PASS.



Cette expérience valide la récupération de

la capacité du cluster, et non la continuité

d'un traitement Spark actif.



\## 7. R04 — Arrêt contrôlé et récupération



\### 7.1. Problème initial



Lors du test manuel précédant la correction,

six conteneurs Hadoop et Spark présentaient

un code de sortie 137.



Les inspections ont identifié des processus

Bash intermédiaires dans la chaîne de lancement

des processus Java.



\### 7.2. Correction



Les scripts de lancement ont été adaptés

pour utiliser exec.



Les JVM des trois services HDFS et des trois

services Spark sont ainsi devenues PID 1.



Cette correction permet aux JVM de recevoir

directement les signaux d'arrêt de Docker.



\### 7.3. Comparaison des codes de sortie



| Code | Avant correction | Après correction |

|---|---|---|

| 137 - SIGKILL | 6 | 0 |

| 143 - SIGTERM | 1 | 7 |

| 0 - Sortie normale | 1 | 1 |



Aucun conteneur n'a été identifié comme OOMKilled

lors du test final.



!\[Comparaison des arrêts](figures/05\_shutdown\_comparison.png)



\### 7.4. Mesures temporelles



| Indicateur | Durée |

|---|---|

| Arrêt automatisé | 14.29 s |

| Redémarrage automatisé | 132.47 s |

| Scénario R04 complet | 179.49 s |



La durée du scénario complet inclut également

les vérifications de persistance.



\### 7.5. Évolution des durées de démarrage



| Exécution | Durée |

|---|---|

| Avant correction | 212.49 s |

| Après correction, test manuel | 165.39 s |

| Après correction, test automatisé | 132.47 s |



La réduction observée entre la première

et la dernière mesure est de 37.66 %.



!\[Comparaison des démarrages](figures/06\_startup\_comparison.png)



Ces mesures proviennent d'exécutions distinctes.

Elles ne constituent pas un benchmark contrôlé

et ne permettent pas d'attribuer toute la

réduction à la correction des scripts.



\### 7.6. Persistance après redémarrage global



\- Message Kafka retrouvé.

\- Enregistrement PostgreSQL retrouvé.

\- Fichier HDFS retrouvé.

\- Deux DataNodes disponibles.

\- Deux Spark Workers disponibles.

\- Huit conteneurs opérationnels.



Statut : PASS.



\## 8. R05 — Configuration invalide



Un fichier d'environnement temporaire vide

a été utilisé pour tester la validation

de la configuration Docker Compose.



Les variables PostgreSQL obligatoires

ont été temporairement retirées du processus

de test.



Docker Compose a rejeté la configuration.



Les variables initiales ont ensuite été restaurées

et la configuration réelle a été validée.



Statut : PASS.



\## 9. Intégrité HDFS



Le contrôle HDFS réalisé après le redémarrage

manuel final a donné les résultats suivants :



| Indicateur | Résultat |

|---|---|

| État HDFS | HEALTHY |

| DataNodes actifs | 2 |

| Facteur moyen de réplication | 2 |

| Blocs examinés | 6 |

| Blocs manquants | 0 |

| Blocs corrompus | 0 |

| Blocs sous-répliqués | 0 |



\## 10. Validation finale



Après les cinq scénarios automatisés,

le Smoke Test V2 a été exécuté.



\- Contrôles réussis : 8.

\- Contrôles échoués : 0.

\- Scénarios de résilience réussis : 5.

\- Scénarios de résilience échoués : 0.



!\[Synthèse de validation](figures/07\_validation\_summary.png)



\## 11. Preuves expérimentales



Campagne automatisée :



results/resilience/20261128\_141446/



Principaux fichiers :



\- resilience\_results.csv

\- shutdown\_exit\_codes.csv

\- shutdown\_duration.txt

\- startup\_duration.txt

\- kafka\_before.txt

\- kafka\_after.txt

\- postgres\_before.txt

\- postgres\_after.txt

\- spark\_before.json

\- spark\_during.json

\- spark\_after.json

\- invalid\_configuration.txt



\## 12. Limites expérimentales



Les tests démontrent la conservation des données

de test et la récupération de l'infrastructure

dans un environnement local au repos.



Ils ne démontrent pas :



\- L'absence de perte sur toutes les données métier.

\- La haute disponibilité d'un cluster Kafka distribué.

\- La continuité d'un traitement Spark actif.

\- La reprise Streaming à partir des checkpoints.

\- La résilience sous forte charge.



Le scénario R06 doit être validé avec

le responsable Spark Streaming.



\## 13. Conclusion



Les cinq scénarios automatisés ont été réussis.



Les arrêts forcés observés avant correction

n'ont pas été reproduits lors du test final.



Les résultats démontrent une amélioration

de la maîtrise opérationnelle et de la

récupération de l'infrastructure locale.



