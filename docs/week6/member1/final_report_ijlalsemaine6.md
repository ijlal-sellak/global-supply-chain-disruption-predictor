

\# Global Supply Chain Disruption Predictor



\## Rapport de réalisation — Semaine 6



\### Infrastructure, Orchestration, Observabilité et Résilience



\*\*Réalisé par :\*\* Ijlal SELLAK  

\*\*Responsabilité :\*\* Membre 1 — Infrastructure \& Orchestration  

\*\*Période :\*\* 23–29 novembre 2026  

\*\*Branche :\*\* feature/member1-week6  

\*\*Version cible :\*\* v0.9  



\---



\## Résumé exécutif



La sixième semaine du projet Global Supply Chain

Disruption Predictor est consacrée à la consolidation

de l'infrastructure Big Data et à la préparation

d'une version candidate reproductible.



Les travaux du Membre 1 ont porté sur l'automatisation

des opérations d'administration, l'amélioration

des contrôles de santé, la supervision des ressources

et la validation expérimentale de la résilience.



Une attention particulière a été accordée à la

préservation des données existantes et à la correction

des arrêts forcés des services Hadoop et Spark.



Les résultats obtenus sont les suivants :



\- Huit services Docker opérationnels.

\- Sept scripts d'administration et de validation.

\- Huit contrôles fonctionnels réussis.

\- Cinq scénarios automatisés de résilience réussis.

\- Aucun arrêt forcé lors du test final.

\- Conservation des données de test après redémarrage.

\- Consommation mémoire moyenne de 1.94 GiB.

\- Arrêt global mesuré à 14.29 secondes.

\- Redémarrage global mesuré à 132.47 secondes.



\---



\## 1. Contexte et problématique



Le projet Global Supply Chain Disruption Predictor

vise à exploiter les technologies Big Data pour

analyser les événements logistiques et anticiper

les risques de perturbation de la chaîne

d'approvisionnement.



L'infrastructure constitue le socle technique

des différentes composantes du projet :



\- Ingestion des événements.

\- Stockage distribué.

\- Traitements Batch et Streaming.

\- Prédiction des risques.

\- Persistance des résultats.

\- Visualisation des indicateurs.



À la fin de la semaine 5, les principaux services

étaient opérationnels.



Cependant, plusieurs améliorations étaient

nécessaires pour faciliter la reproductibilité,

la supervision et la récupération après incident.



La problématique de cette semaine consiste donc

à transformer une infrastructure fonctionnelle

en une infrastructure automatisée, observable

et capable de récupérer après des interruptions

contrôlées.



\## 2. Objectifs de la semaine 6



Les objectifs définis pour le Membre 1 sont :



1\. Auditer l'infrastructure existante.

2\. Préserver les réalisations précédentes.

3\. Centraliser les opérations de déploiement.

4\. Améliorer les contrôles de santé.

5\. Automatiser les tests fonctionnels.

6\. Collecter les métriques et les journaux.

7\. Tester la persistance des données.

8\. Corriger les problèmes d'arrêt forcé.

9\. Automatiser les scénarios de résilience.

10\. Documenter les procédures opérationnelles.



\## 3. Audit initial



\### 3.1. Audit du repository



La branche feature/member1-week6 a été créée

à partir de la branche main synchronisée.



Commit de référence : 426d455.



Les opérations d'audit ont permis de vérifier :



\- L'état du repository Git.

\- L'historique des modifications.

\- Les branches des autres membres.

\- Les fichiers Docker Compose.

\- Les scripts existants.

\- Les configurations d'environnement.

\- Les volumes persistants.



Aucune reconstruction complète du repository

n'a été effectuée.



\### 3.2. Environnement technique



| Composant | Configuration |

|---|---|

| Système hôte | Windows |

| Processeur | Intel Core i5-8265U |

| RAM physique | Environ 8 Go |

| Mémoire Docker | 7.646 GiB |

| Docker Compose | v5.5.1 |

| Hadoop | 3.2.1 |

| Spark | 3.5.6 |

| Kafka | 3.6 |

| PostgreSQL | 16 |



\### 3.3. Problèmes identifiés



L'audit a mis en évidence plusieurs axes

d'amélioration :



\- Absence de scripts centralisés d'administration.

\- Contrôles Spark Worker insuffisamment précis.

\- Arrêts forcés de certains conteneurs.

\- Absence de tests de résilience automatisés.

\- Besoin de documentation actualisée.

\- Espace disque disponible limité.



Les corrections ont été réalisées de manière

progressive afin de préserver les composants

et les données existantes.



\## 4. Architecture de l'infrastructure



L'infrastructure repose sur huit services

Docker interconnectés à travers un réseau commun.



!\[Architecture de l'infrastructure](figures/01\_infrastructure\_architecture.png)



\*Figure 1 — Architecture logique de l'infrastructure.\*



\### 4.1. Couche d'ingestion



Apache Kafka assure la réception et la mise

à disposition des événements logistiques.



Le broker utilise le mode KRaft.



Les communications internes utilisent

kafka:9092, tandis que les producteurs externes

peuvent utiliser localhost:9094.



\### 4.2. Couche de stockage distribué



HDFS comprend un NameNode et deux DataNodes.



Le NameNode assure la gestion des métadonnées.



Les DataNodes assurent le stockage et la

réplication des blocs de données.



Le facteur de réplication configuré est de deux.



\### 4.3. Couche de traitement



Apache Spark repose sur un Master et deux Workers.



Chaque Worker dispose d'un core et de 1024 MiB

de mémoire configurée.



La capacité totale du cluster est donc de

deux cores et de 2048 MiB.



\### 4.4. Couche de persistance relationnelle



PostgreSQL assure le stockage relationnel

des résultats produits par les traitements.



Le service est accessible sur postgres:5432

depuis le réseau Docker et sur 127.0.0.1:5433

depuis la machine hôte.



\### 4.5. Persistance



Cinq volumes Docker persistants sont utilisés :



\- namenode\_data

\- datanode1\_data

\- datanode2\_data

\- kafka\_data

\- postgres\_data



Ces volumes permettent de conserver les données

lors des arrêts et redémarrages des services.



\## 5. Automatisation de l'infrastructure



Sept scripts ont été développés dans

le dossier infra/scripts/.



| Script | Responsabilité |

|---|---|

| setup.bat | Installation et préparation |

| start.bat | Démarrage automatisé |

| stop.bat | Arrêt contrôlé |

| status.bat | Consultation des services |

| smoke\_test.ps1 | Validation fonctionnelle |

| monitor.ps1 | Supervision et collecte |

| resilience\_test.ps1 | Tests de résilience |



\### 5.1. Installation automatisée



Le script setup.bat vérifie Docker, Docker Compose

et la configuration d'environnement.



Il prépare l'image Spark personnalisée

lorsqu'elle est absente.



Il déclenche ensuite le démarrage

de l'infrastructure.



\### 5.2. Démarrage automatisé



Le script start.bat valide la configuration

Docker Compose avant de démarrer les services.



L'option --wait permet d'attendre la disponibilité

des conteneurs selon leurs contrôles de santé.



\### 5.3. Arrêt contrôlé



Le script stop.bat utilise une période

de grâce de 60 secondes.



Les volumes persistants sont conservés.



\### 5.4. Supervision



Le script monitor.ps1 collecte automatiquement

les métriques, les journaux et les informations

sur l'état du cluster.



\### 5.5. Tests de résilience



Le script resilience\_test.ps1 reproduit cinq

scénarios d'interruption et de récupération.



Les interruptions nécessitent une autorisation

explicite de l'utilisateur.



\## 6. Amélioration des healthchecks



Les contrôles de santé permettent de distinguer

un conteneur simplement démarré d'un service

considéré comme disponible.



Le contrôle initial des Spark Workers pouvait

détecter une commande contenant le nom de la

classe Worker sans garantir la présence

du processus Java réel.



Le contrôle a été corrigé afin de vérifier

simultanément :



\- La présence d'un processus Java.

\- La classe org.apache.spark.deploy.worker.Worker.



Les autres contrôles reposent notamment sur :



\- La disponibilité du broker Kafka.

\- La connexion TCP au Spark Master.

\- La disponibilité PostgreSQL avec pg\_isready.

\- Les contrôles HDFS fournis par les images.



Le Smoke Test complète ces contrôles avec

des validations fonctionnelles.



\## 7. Validation fonctionnelle autonome



Le Smoke Test V2 réalise huit contrôles.



| Contrôle | Résultat |

|---|---|

| Configuration Docker Compose | PASS |

| Huit conteneurs disponibles | PASS |

| Deux DataNodes actifs | PASS |

| Écriture et lecture HDFS | PASS |

| Disponibilité Kafka | PASS |

| Deux Spark Workers actifs | PASS |

| Requête PostgreSQL | PASS |

| Connectivité interne | PASS |



Le test HDFS crée un fichier temporaire

avec un identifiant unique.



Son contenu est vérifié avant suppression.



Le test Kafka vérifie la disponibilité

du broker et initialise un topic dédié.



Le test PostgreSQL exécute une requête SELECT 1.



Le résultat final est de huit contrôles

réussis sur huit.



\## 8. Observabilité et monitoring



\### 8.1. Méthodologie



Une campagne de monitoring a été réalisée

le 28 novembre 2026.



Elle comprend trois échantillons pour chacun

des huit services, soit 24 observations.



Les métriques collectées comprennent :



\- Utilisation CPU.

\- Consommation mémoire.

\- Pourcentage mémoire.

\- Entrées et sorties réseau.

\- Entrées et sorties disque.

\- Nombre de processus.



\### 8.2. Consommation mémoire



!\[Consommation mémoire](figures/02\_memory\_usage.png)



\*Figure 2 — Consommation mémoire moyenne par service.\*



| Service | Mémoire moyenne |

|---|---:|

| Kafka | 484.433 MiB |

| NameNode | 295.167 MiB |

| DataNode 2 | 280.800 MiB |

| DataNode 1 | 250.800 MiB |

| Spark Master | 240.533 MiB |

| Spark Worker 2 | 218.333 MiB |

| Spark Worker 1 | 198.433 MiB |

| PostgreSQL | 19.437 MiB |



La consommation moyenne totale mesurée est

de 1987.94 MiB, soit environ 1.94 GiB.



Cette valeur représente approximativement

25.4 % de la mémoire disponible pour Docker.



Kafka est le composant présentant la

consommation mémoire moyenne la plus élevée.



\### 8.3. Utilisation CPU



!\[Utilisation CPU](figures/03\_cpu\_usage.png)



\*Figure 3 — Évolution de l'utilisation CPU.\*



| Service | CPU moyen | CPU maximal |

|---|---:|---:|

| Kafka | 20.637 % | 57.730 % |

| Spark Worker 2 | 8.663 % | 25.710 % |

| PostgreSQL | 2.683 % | 8.040 % |

| DataNode 2 | 0.963 % | 1.750 % |

| NameNode | 0.363 % | 0.460 % |

| DataNode 1 | 0.350 % | 0.560 % |

| Spark Master | 0.150 % | 0.160 % |

| Spark Worker 1 | 0.127 % | 0.140 % |



Des pics CPU ont été observés pendant

le premier échantillon, notamment pour Kafka.



Les échantillons suivants présentent des

valeurs nettement inférieures.



La cause précise de ces pics n'a pas été

isolée expérimentalement.



Ces observations concernent une infrastructure

au repos et ne constituent pas un benchmark

de performance sous charge.



\## 9. Validation de la résilience



Cinq scénarios automatisés ont été exécutés.



!\[Scénarios de résilience](figures/04\_resilience\_duration.png)



\*Figure 4 — Durées des scénarios automatisés.\*



| ID | Scénario | Durée | Résultat |

|---|---|---:|---|

| R01 | Persistance Kafka | 57.73 s | PASS |

| R02 | Persistance PostgreSQL | 19.33 s | PASS |

| R03 | Récupération Spark Worker | 25.18 s | PASS |

| R04 | Arrêt et récupération globale | 179.49 s | PASS |

| R05 | Configuration invalide | 0.75 s | PASS |



La durée cumulée des scénarios est

de 282.48 secondes.



\### 9.1. Persistance Kafka



Un message unique a été produit dans un topic

de test isolé.



Le broker a ensuite été redémarré.



Le message a été retrouvé après récupération.



La comparaison des fichiers avant et après

redémarrage n'a détecté aucune différence.



\### 9.2. Persistance PostgreSQL



Un enregistrement de test unique a été inséré

dans une table dédiée.



PostgreSQL a été redémarré.



L'enregistrement a été retrouvé après

récupération du service.



La comparaison des fichiers avant et après

n'a détecté aucune différence.



\### 9.3. Récupération Spark Worker



Le deuxième Spark Worker a été arrêté.



Le nombre de Workers actifs est passé de

deux à un.



Après redémarrage, les deux Workers étaient

de nouveau disponibles.



La capacité initiale du cluster a été restaurée.



\### 9.4. Récupération globale



L'ensemble des huit services a été arrêté

puis redémarré.



Les données de test Kafka, PostgreSQL et HDFS

ont été retrouvées après récupération.



\### 9.5. Configuration invalide



Une configuration temporaire ne contenant

pas les variables PostgreSQL obligatoires

a été soumise à Docker Compose.



La configuration invalide a été rejetée.



La configuration réelle a ensuite été

validée avec succès.



\## 10. Correction des arrêts forcés



\### 10.1. Analyse du problème



Lors d'un test manuel, six conteneurs Hadoop

et Spark se sont arrêtés avec le code 137.



Les inspections ont montré que les processus

Java étaient lancés par des scripts Bash

intermédiaires.



Cette structure pouvait empêcher une

transmission correcte des signaux d'arrêt.



\### 10.2. Solution apportée



Les scripts de lancement ont été adaptés

afin d'utiliser exec.



Les processus Java des services Hadoop

et Spark sont ainsi devenus PID 1.



Les modifications ont été intégrées par

des montages Docker en lecture seule.



Les scripts concernés sont :



\- namenode-run.sh

\- datanode-run.sh

\- start-master.sh

\- start-worker.sh

\- spark-daemon.sh



Des règles Git ont été ajoutées afin

de préserver les fins de ligne LF.



\### 10.3. Résultats expérimentaux



!\[Comparaison des arrêts](figures/05\_shutdown\_comparison.png)



\*Figure 5 — Codes de sortie avant et après correction.\*



| Code de sortie | Avant | Après |

|---|---:|---:|

| 137 - SIGKILL | 6 | 0 |

| 143 - SIGTERM | 1 | 7 |

| 0 - Sortie normale | 1 | 1 |



Aucun conteneur n'a présenté un code 137

lors du test automatisé final.



Aucun conteneur n'a été identifié comme

OOMKilled.



Les codes 143 indiquent une terminaison

associée au signal SIGTERM.



Les journaux Hadoop, Kafka et PostgreSQL

ont également fourni des confirmations

d'arrêt lors du test manuel précédent.



\## 11. Mesures de récupération



\### 11.1. Arrêt et redémarrage



| Indicateur | Durée |

|---|---:|

| Arrêt automatisé | 14.29 s |

| Redémarrage automatisé | 132.47 s |

| Scénario R04 complet | 179.49 s |



\### 11.2. Comparaison des démarrages



!\[Comparaison des démarrages](figures/06\_startup\_comparison.png)



\*Figure 6 — Évolution des durées de démarrage.\*



| Exécution | Durée |

|---|---:|

| Avant correction | 212.49 s |

| Après correction, test manuel | 165.39 s |

| Après correction, test automatisé | 132.47 s |



La réduction observée entre la première

et la dernière mesure est de 37.66 %.



Les expériences ont été réalisées dans

des conditions non strictement identiques.



Cette réduction ne doit donc pas être

interprétée comme un gain de performance

causal démontré par un benchmark contrôlé.



\## 12. Intégrité des données HDFS



Le contrôle d'intégrité réalisé après

le redémarrage manuel final a confirmé :



| Indicateur | Résultat |

|---|---|

| État global | HEALTHY |

| DataNodes actifs | 2 |

| Blocs examinés | 6 |

| Blocs manquants | 0 |

| Blocs corrompus | 0 |

| Blocs sous-répliqués | 0 |

| Réplication moyenne | 2 |



Les fichiers de test existants ont été

retrouvés après redémarrage.



Ces résultats concernent les données

présentes au moment du contrôle.



\## 13. Synthèse de la validation



!\[Synthèse des tests](figures/07\_validation\_summary.png)



\*Figure 7 — Synthèse de la validation technique.\*



| Catégorie | Réussis | Échoués |

|---|---:|---:|

| Smoke Test V2 | 8 | 0 |

| Résilience automatisée | 5 | 0 |

| Total | 13 | 0 |



Le taux de réussite des contrôles

et scénarios exécutés est de 100 %.



Ce taux ne couvre pas les scénarios

collectifs encore non exécutés.



\## 14. Sécurité et maintenabilité



Les mesures suivantes ont été appliquées :



\- Exclusion du fichier .env de Git.

\- Exclusion des sauvegardes locales.

\- Conservation des volumes persistants.

\- Utilisation de données de test isolées.

\- Confirmation avant interruption des services.

\- Montages des scripts en lecture seule.

\- Conservation des fins de ligne LF.

\- Centralisation des commandes.

\- Documentation des procédures de récupération.



Les journaux doivent être examinés avant

publication afin d'exclure les secrets

et les informations sensibles.



\## 15. Livrables produits



\### 15.1. Scripts techniques



Sept scripts d'administration et de validation.



Cinq scripts Bash adaptés pour améliorer

la gestion des signaux d'arrêt.



\### 15.2. Documentation



\- README.md

\- infrastructure\_audit.md

\- service\_matrix.md

\- deployment\_guide.md

\- resilience\_report.md

\- recovery\_guide.md

\- final\_report.md



\### 15.3. Preuves expérimentales



\- Rapports CSV.

\- Journaux Docker.

\- Métriques de monitoring.

\- États du cluster Spark.

\- Codes de sortie.

\- Mesures temporelles.

\- Comparaisons de persistance.

\- Sept figures générées automatiquement.



\## 16. Limites et travaux restants



Les résultats démontrent la récupération

de l'infrastructure locale au repos

avec des données de test contrôlées.



Les éléments suivants restent à valider :



| Travail | Statut |

|---|---|

| Installation indépendante depuis un nouveau clone | Pending |

| Reprise Streaming avec checkpoints | Pending |

| Validation collective de bout en bout | Pending |

| Résilience pendant un traitement actif | Pending |

| Benchmark sous charge contrôlée | Pending |



Le broker Kafka unique et le NameNode unique

constituent des points de défaillance potentiels.



L'architecture actuelle est destinée à un

environnement académique local et ne constitue

pas une infrastructure de production

à haute disponibilité.



\## 17. Perspectives pour la semaine 7



Les travaux proposés pour la semaine suivante

sont les suivants :



\- Validation collective du pipeline complet.

\- Vérification des interfaces entre les membres.

\- Comparaison des identifiants des événements.

\- Validation des checkpoints Spark Streaming.

\- Correction des anomalies d'intégration.

\- Vérification de la reproductibilité.

\- Préparation de la démonstration finale.



\## Conclusion générale



La semaine 6 a permis de consolider

l'infrastructure du projet Global Supply Chain

Disruption Predictor.



Les opérations d'installation, de démarrage,

d'arrêt, de supervision et de validation

ont été centralisées dans des scripts dédiés.



Les problèmes d'arrêt forcé ont été corrigés

et les résultats ont été confirmés par une

campagne automatisée de résilience.



Les cinq scénarios de résilience et les huit

contrôles fonctionnels ont été réussis.



L'infrastructure dispose désormais d'une base

opérationnelle, documentée et testée pour

l'intégration collective de la version

candidate v0.9.



\---



\*\*Responsable :\*\* Ijlal SELLAK  

\*\*Membre 1 — Infrastructure \& Orchestration\*\*  

\*\*Global Supply Chain Disruption Predictor — 2026\*\*



