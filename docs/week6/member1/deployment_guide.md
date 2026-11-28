

\# Week 6 — Deployment Guide



\## 1. Présentation



Ce guide décrit la procédure d'installation,

de démarrage et de validation de l'infrastructure

du projet Global Supply Chain Disruption Predictor.



Responsable : Ijlal SELLAK — Membre 1

Version cible : v0.9

Date : 28 novembre 2026



\## 2. Prérequis



\- Windows avec Docker Desktop.

\- Docker Compose compatible avec l'option --wait.

\- Git.

\- PowerShell.

\- Python pour la génération des figures.

\- Environ 8 Go de RAM pour la configuration locale.

\- Espace disque suffisant pour les images Docker.



Docker Desktop doit être démarré avant toute opération.



\## 3. Récupération du repository



Après intégration de la branche Week 6 dans main :



```bash

git clone https://github.com/ijlal-sellak/global-supply-chain-disruption-predictor.git

cd global-supply-chain-disruption-predictor

```



Avant la fusion, utiliser la branche

feature/member1-week6 une fois publiée.



\## 4. Configuration de l'environnement



Depuis CMD :



```cmd

copy .env.example .env

notepad .env

```



Cette copie doit être réalisée uniquement si

le fichier .env n'existe pas encore.



Configurer les variables suivantes :



\- POSTGRES\_USER

\- POSTGRES\_PASSWORD

\- POSTGRES\_DB



Remplacer le mot de passe fourni comme exemple.



Le fichier .env ne doit jamais être publié sur GitHub.



\## 5. Installation automatisée



```cmd

infra\\scripts\\setup.bat

```



Ce script réalise :



1\. Vérification de Docker.

2\. Vérification de Docker Compose.

3\. Vérification de la configuration.

4\. Préparation de l'image Spark personnalisée.

5\. Démarrage des services.

6\. Vérification de leur disponibilité.



L'image Spark personnalisée est construite

uniquement si elle est absente.



\## 6. Démarrage de l'infrastructure



```cmd

infra\\scripts\\start.bat

```



Le script valide la configuration Docker Compose

et attend que les services soient disponibles.



Résultat attendu :



INFRASTRUCTURE STARTUP: PASS



\## 7. Consultation de l'état des services



```cmd

infra\\scripts\\status.bat

```



Cette commande affiche :



\- L'état des conteneurs.

\- Les ressources consommées.

\- L'utilisation du stockage Docker.



\## 8. Interfaces disponibles



| Interface | Adresse |

|---|---|

| HDFS NameNode | http://localhost:9870 |

| Spark Master | http://localhost:8080 |

| Spark Master API | http://localhost:8080/json/ |

| Kafka depuis Windows | localhost:9094 |

| PostgreSQL depuis Windows | 127.0.0.1:5433 |



Les services internes utilisent les noms DNS

du réseau Docker.



\## 9. Validation fonctionnelle



```cmd

powershell -NoProfile -ExecutionPolicy Bypass -File infra\\scripts\\smoke\_test.ps1

```



Le Smoke Test vérifie huit éléments :



1\. Configuration Docker Compose.

2\. Disponibilité des huit conteneurs.

3\. Présence de deux DataNodes.

4\. Écriture et lecture HDFS.

5\. Disponibilité de Kafka.

6\. Présence de deux Spark Workers.

7\. Exécution d'une requête PostgreSQL.

8\. Connectivité interne Spark, Kafka et PostgreSQL.



Résultat attendu :



Passed: 8

Failed: 0

SMOKE TEST: PASS



\## 10. Monitoring



```cmd

powershell -NoProfile -ExecutionPolicy Bypass -File infra\\scripts\\monitor.ps1

```



Le script collecte :



\- Les métriques CPU.

\- La consommation mémoire.

\- Les entrées et sorties réseau.

\- Les entrées et sorties disque.

\- Les journaux des services.

\- L'état du cluster Spark.



Les résultats sont enregistrés dans :



docs/week6/member1/results/monitoring/



\## 11. Tests de résilience



Les tests doivent être exécutés uniquement

lorsqu'aucun traitement métier n'est actif.



```cmd

powershell -NoProfile -ExecutionPolicy Bypass -File infra\\scripts\\resilience\_test.ps1 -AllowDisruption

```



Confirmer l'autorisation en saisissant YES.



Les cinq scénarios couvrent Kafka, PostgreSQL,

Spark, le redémarrage global et la détection

des configurations invalides.



Les résultats sont enregistrés dans :



docs/week6/member1/results/resilience/



\## 12. Arrêt contrôlé



```cmd

infra\\scripts\\stop.bat

```



Le script utilise une période de grâce de

60 secondes afin de permettre l'arrêt des services.



Les volumes persistants sont conservés.



Ne jamais utiliser docker compose down -v

sans sauvegarde et autorisation préalable.



\## 13. Génération des figures



Activer l'environnement Python existant :



```cmd

.venv\\Scripts\\activate

```



Installer les dépendances documentaires :



```cmd

python -m pip install -r docs\\week6\\member1\\scripts\\requirements.txt

```



Générer les figures :



```cmd

python docs\\week6\\member1\\scripts\\generate\_figures.py

```



Les sept figures sont disponibles dans :



docs/week6/member1/figures/



Le script utilise les campagnes expérimentales

enregistrées le 28 novembre 2026.



\## 14. Validation du déploiement



Le déploiement est considéré comme fonctionnel

lorsque les conditions suivantes sont satisfaites :



\- Huit conteneurs disponibles.

\- Deux DataNodes actifs.

\- Deux Spark Workers actifs.

\- Kafka accessible.

\- PostgreSQL accessible.

\- Smoke Test réussi avec huit contrôles PASS.



\## 15. Limites



La procédure a été validée sur l'environnement

local du Membre 1 avec une image Spark déjà présente.



Une validation indépendante depuis un nouveau

clone reste nécessaire pour confirmer

la reproductibilité complète.



