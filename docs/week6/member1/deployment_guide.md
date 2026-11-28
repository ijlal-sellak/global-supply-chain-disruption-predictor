# Week 6 — Deployment Guide

## Global Supply Chain Disruption Predictor

**Responsable :** Ijlal SELLAK — Membre 1  
**Rôle :** Infrastructure & Orchestration  
**Version cible :** v0.9  
**Date :** 28 novembre 2026  
**Branche :** `feature/member1-week6`

---

## 1. Présentation

Ce guide décrit la procédure d'installation, de configuration, de démarrage et de validation de l'infrastructure du projet Global Supply Chain Disruption Predictor.

Il permet aux membres du projet de déployer l'environnement Big Data en suivant une procédure centralisée, tout en préservant les données persistantes.

![Architecture de l'infrastructure](figures/01_infrastructure_architecture.png)

*Figure 1 — Architecture logique de l'infrastructure Big Data.*

## 2. Prérequis

### 2.1. Prérequis logiciels

| Logiciel | Utilisation |
|---|---|
| Windows | Système d'exploitation hôte |
| Docker Desktop | Exécution des conteneurs |
| Docker Compose | Orchestration des services |
| Git | Gestion des versions |
| PowerShell | Exécution des scripts de validation |
| Python | Génération des figures expérimentales |

Docker Compose doit être compatible avec l'option `--wait`.

### 2.2. Prérequis matériels

| Ressource | Configuration locale de référence |
|---|---|
| Processeur | Intel Core i5-8265U |
| RAM physique | Environ 8 Go |
| Mémoire disponible pour Docker | 7.646 GiB |
| Stockage | Espace suffisant pour les images et les volumes Docker |

Docker Desktop doit être démarré avant toute opération.

### 2.3. Vérification des outils

Depuis Windows CMD :

```cmd
docker --version
docker compose version
git --version
python --version
```

Vérifier également que le moteur Docker est disponible :

```cmd
docker info
```

## 3. Récupération du repository

### 3.1. Après intégration dans main

Après intégration de la branche Week 6 dans `main`, exécuter :

```cmd
git clone https://github.com/ijlal-sellak/global-supply-chain-disruption-predictor.git
cd global-supply-chain-disruption-predictor
```

### 3.2. Avant intégration dans main

Une fois la branche `feature/member1-week6` publiée, il est possible de récupérer directement cette version :

```cmd
git clone -b feature/member1-week6 https://github.com/ijlal-sellak/global-supply-chain-disruption-predictor.git
cd global-supply-chain-disruption-predictor
```

### 3.3. Repository déjà présent

Si le repository existe déjà localement :

```cmd
git status
git fetch origin
```

Après avoir vérifié que les modifications locales sont sauvegardées :

```cmd
git switch feature/member1-week6
git pull --ff-only origin feature/member1-week6
```

Cette procédure suppose que la branche distante a déjà été publiée.

Toutes les commandes suivantes doivent être exécutées depuis la racine du repository.

## 4. Configuration de l'environnement

### 4.1. Création du fichier d'environnement

Depuis Windows CMD :

```cmd
if not exist .env copy .env.example .env
```

Cette commande permet de créer le fichier `.env` uniquement lorsqu'il n'existe pas encore, sans écraser une configuration existante.

### 4.2. Configuration des variables

Ouvrir le fichier :

```cmd
notepad .env
```

Configurer les variables suivantes :

| Variable | Description |
|---|---|
| `POSTGRES_USER` | Utilisateur PostgreSQL |
| `POSTGRES_PASSWORD` | Mot de passe PostgreSQL |
| `POSTGRES_DB` | Nom de la base de données |

Remplacer le mot de passe fourni comme exemple avant le premier démarrage.

Si un volume PostgreSQL existe déjà, les identifiants doivent rester cohérents avec ceux de la base initialisée.

### 4.3. Protection des paramètres sensibles

Le fichier `.env` contient des paramètres sensibles et ne doit jamais être publié sur GitHub.

Vérifier son exclusion du versionnement :

```cmd
git check-ignore .env
```

Résultat attendu :

```text
.env
```

### 4.4. Validation de la configuration

```cmd
docker compose --env-file .env -f infra\docker-compose.yml config --quiet
```

Une configuration valide doit être acceptée sans erreur.

## 5. Installation automatisée

### 5.1. Exécution du script setup

```cmd
infra\scripts\setup.bat
```

### 5.2. Fonctionnement du script

Le script `setup.bat` réalise les opérations suivantes :

1. Vérification de la disponibilité de Docker.
2. Vérification de Docker Compose.
3. Vérification du fichier d'environnement.
4. Validation de la configuration Docker Compose.
5. Préparation de l'image Spark personnalisée.
6. Démarrage des services.
7. Vérification de leur disponibilité.

L'image Spark personnalisée est construite uniquement si elle est absente.

Si le fichier `.env` est absent, le script crée une configuration à partir de `.env.example` et demande de la compléter avant de poursuivre.

### 5.3. Image Spark personnalisée

| Paramètre | Configuration |
|---|---|
| Image personnalisée | `supply-chain-spark:3.5` |
| Image de base | `bitnamilegacy/spark:3.5` |
| Dockerfile | `infra/spark/Dockerfile` |
| Dépendance supplémentaire | `psycopg2-binary==2.9.11` |

La construction conditionnelle évite les reconstructions inutiles et réduit l'utilisation du stockage local.

## 6. Démarrage de l'infrastructure

### 6.1. Démarrage automatisé

```cmd
infra\scripts\start.bat
```

Le script valide la configuration Docker Compose et attend que les services soient disponibles.

Il utilise notamment l'option `--wait` avec un délai maximal d'attente de 300 secondes.

### 6.2. Résultat attendu

```text
INFRASTRUCTURE STARTUP: PASS
```

### 6.3. Services démarrés

| Service | État attendu |
|---|---|
| HDFS NameNode | Healthy |
| HDFS DataNode 1 | Healthy |
| HDFS DataNode 2 | Healthy |
| Kafka | Healthy |
| Spark Master | Healthy |
| Spark Worker 1 | Healthy |
| Spark Worker 2 | Healthy |
| PostgreSQL | Healthy |

Les huit services doivent être disponibles avant le lancement des traitements métier.

Le Smoke Test doit ensuite confirmer leur disponibilité fonctionnelle.

## 7. Consultation de l'état des services

### 7.1. Script de consultation

```cmd
infra\scripts\status.bat
```

Cette commande affiche :

- L'état des conteneurs.
- Les ressources consommées.
- L'utilisation CPU.
- La consommation mémoire.
- L'utilisation du stockage Docker.

### 7.2. Commandes complémentaires

Afficher l'état des conteneurs :

```cmd
docker compose --env-file .env -f infra\docker-compose.yml ps -a
```

Afficher les ressources utilisées :

```cmd
docker stats --no-stream
```

Afficher l'utilisation du stockage Docker :

```cmd
docker system df
```

### 7.3. Consommation mémoire observée

![Consommation mémoire](figures/02_memory_usage.png)

*Figure 2 — Consommation mémoire moyenne des huit services.*

La consommation mémoire moyenne mesurée pendant la campagne de monitoring est d'environ 1.94 GiB.

Cette mesure correspond à une infrastructure principalement au repos.

## 8. Interfaces disponibles

### 8.1. Accès depuis la machine hôte

| Interface | Adresse |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| Spark Master | http://localhost:8080 |
| Spark Master API | http://localhost:8080/json/ |
| Kafka depuis Windows | `localhost:9094` |
| PostgreSQL depuis Windows | `127.0.0.1:5433` |

### 8.2. Communications internes

| Service | Adresse interne |
|---|---|
| HDFS | `hdfs://namenode:9000` |
| Kafka | `kafka:9092` |
| Spark Master | `spark://spark-master:7077` |
| PostgreSQL | `postgres:5432` |

Les services internes utilisent les noms DNS du réseau Docker `bigdata-network`.

Il est recommandé d'utiliser les noms des services plutôt que les adresses IP dynamiques des conteneurs.

## 9. Validation fonctionnelle

### 9.1. Exécution du Smoke Test V2

```cmd
powershell -NoProfile -ExecutionPolicy Bypass -File infra\scripts\smoke_test.ps1
```

### 9.2. Contrôles réalisés

| ID | Contrôle | Résultat attendu |
|---|---|---|
| S01 | Configuration Docker Compose | PASS |
| S02 | Disponibilité des huit conteneurs | PASS |
| S03 | Présence de deux DataNodes | PASS |
| S04 | Écriture et lecture HDFS | PASS |
| S05 | Disponibilité de Kafka | PASS |
| S06 | Présence de deux Spark Workers | PASS |
| S07 | Exécution d'une requête PostgreSQL | PASS |
| S08 | Connectivité interne Spark vers Kafka et PostgreSQL | PASS |

### 9.3. Résultat attendu

```text
Passed: 8
Failed: 0
SMOKE TEST: PASS
```

Vérifier le code de retour :

```cmd
echo %ERRORLEVEL%
```

Résultat attendu :

```text
0
```

En cas d'échec, consulter le contrôle concerné avant de lancer les traitements métier.

## 10. Monitoring

### 10.1. Exécution du script

```cmd
powershell -NoProfile -ExecutionPolicy Bypass -File infra\scripts\monitor.ps1
```

### 10.2. Informations collectées

Le script collecte automatiquement :

- Les métriques CPU.
- La consommation mémoire.
- Les entrées et sorties réseau.
- Les entrées et sorties disque.
- Les journaux des services.
- L'état du cluster Spark.
- L'utilisation du stockage Docker.
- Les avertissements et erreurs détectés.

### 10.3. Emplacement des résultats

Les résultats sont enregistrés dans des dossiers horodatés sous :

`docs/week6/member1/results/monitoring/`

La campagne de référence du 28 novembre 2026 est disponible ici :

[Campagne de monitoring](results/monitoring/20261128_124630/)

### 10.4. Résultats de référence

| Indicateur | Résultat |
|---|---|
| Conteneurs supervisés | 8 |
| Échantillons par service | 3 |
| Nombre total d'observations | 24 |
| Intervalle configuré | 10 secondes |
| Mémoire moyenne totale | 1.94 GiB |
| Spark Workers actifs | 2 |
| Cores Spark | 2 |
| Mémoire Spark | 2048 MiB |

![Utilisation CPU](figures/03_cpu_usage.png)

*Figure 3 — Utilisation CPU pendant la campagne de monitoring.*

Ces mesures ne constituent pas un benchmark de performance sous charge.

## 11. Tests de résilience

### 11.1. Conditions préalables

Les tests de résilience provoquent des interruptions contrôlées des services.

Avant leur exécution :

- Vérifier l'absence de traitements métier actifs.
- Informer les autres membres du projet.
- Vérifier la disponibilité des huit services.
- Préserver les volumes persistants.
- Obtenir l'autorisation d'interrompre les services.

### 11.2. Exécution de la campagne

```cmd
powershell -NoProfile -ExecutionPolicy Bypass -File infra\scripts\resilience_test.ps1 -AllowDisruption
```

Confirmer l'autorisation en saisissant :

```text
YES
```

### 11.3. Scénarios exécutés

| ID | Scénario | Résultat de référence |
|---|---|---|
| R01 | Persistance Kafka | PASS |
| R02 | Persistance PostgreSQL | PASS |
| R03 | Récupération Spark Worker | PASS |
| R04 | Arrêt et récupération globale | PASS |
| R05 | Configuration invalide | PASS |

![Durée des scénarios](figures/04_resilience_duration.png)

*Figure 4 — Durées des scénarios automatisés de résilience.*

### 11.4. Emplacement des résultats

Les résultats sont enregistrés dans :

`docs/week6/member1/results/resilience/`

La campagne de référence est disponible ici :

[Campagne de résilience automatisée](results/resilience/20261128_141446/)

### 11.5. Validation après les interruptions

À la fin de la campagne, vérifier :

- La disponibilité des huit services.
- La récupération des deux Spark Workers.
- La disponibilité des deux DataNodes.
- La conservation des données de test.
- La réussite du Smoke Test final.

La reprise Spark Streaming avec checkpoints constitue un scénario complémentaire qui reste à valider collectivement.

## 12. Arrêt contrôlé

### 12.1. Exécution du script

Après coordination avec les responsables des traitements actifs :

```cmd
infra\scripts\stop.bat
```

Le script utilise une période de grâce de 60 secondes afin de permettre l'arrêt des services.

Les volumes persistants sont conservés.

### 12.2. Vérification de l'arrêt

```cmd
docker compose --env-file .env -f infra\docker-compose.yml ps -a
```

### 12.3. Résultats expérimentaux

| Indicateur | Résultat observé |
|---|---|
| Durée d'arrêt automatisé | 14.29 secondes |
| Conteneurs arrêtés avec le code 137 | 0 |
| Conteneurs arrêtés avec le code 143 | 7 |
| Conteneurs arrêtés avec le code 0 | 1 |
| Conteneurs OOMKilled | 0 |

![Comparaison des arrêts](figures/05_shutdown_comparison.png)

*Figure 5 — Comparaison des codes de sortie avant et après correction.*

### 12.4. Précautions

- Ne pas supprimer les volumes persistants.
- Ne pas interrompre les traitements actifs sans coordination.
- Ne pas reformater le NameNode.
- Ne jamais utiliser `docker compose down -v` sans sauvegarde et autorisation préalable.

## 13. Génération des figures

### 13.1. Préparation de l'environnement Python

Si aucun environnement virtuel n'existe encore :

```cmd
if not exist .venv\Scripts\python.exe python -m venv .venv
```

Activer l'environnement Python :

```cmd
.venv\Scripts\activate
```

### 13.2. Installation des dépendances

```cmd
python -m pip install -r docs\week6\member1\scripts\requirements.txt
```

Les dépendances utilisées sont :

| Bibliothèque | Version |
|---|---|
| pandas | 3.1.1 |
| matplotlib | 3.11.2 |

### 13.3. Génération automatique

```cmd
python docs\week6\member1\scripts\generate_figures.py
```

Résultat attendu :

```text
FIGURES GENERATION: PASS
```

### 13.4. Figures produites

| Figure | Description |
|---|---|
| [01_infrastructure_architecture.png](figures/01_infrastructure_architecture.png) | Architecture logique |
| [02_memory_usage.png](figures/02_memory_usage.png) | Consommation mémoire |
| [03_cpu_usage.png](figures/03_cpu_usage.png) | Utilisation CPU |
| [04_resilience_duration.png](figures/04_resilience_duration.png) | Durées des scénarios |
| [05_shutdown_comparison.png](figures/05_shutdown_comparison.png) | Comparaison des codes de sortie |
| [06_startup_comparison.png](figures/06_startup_comparison.png) | Comparaison des démarrages |
| [07_validation_summary.png](figures/07_validation_summary.png) | Synthèse des validations |

Les sept figures sont disponibles dans :

`docs/week6/member1/figures/`

Le script utilise les campagnes expérimentales enregistrées le 28 novembre 2026.

Pour visualiser une nouvelle campagne, les chemins des fichiers de résultats utilisés par le script devront être adaptés.

## 14. Validation du déploiement

Le déploiement est considéré comme fonctionnel lorsque les conditions suivantes sont satisfaites :

| Critère | Résultat attendu |
|---|---|
| Configuration Docker Compose | Valide |
| Conteneurs disponibles | 8/8 |
| DataNodes actifs | 2/2 |
| Spark Workers actifs | 2/2 |
| Kafka accessible | PASS |
| PostgreSQL accessible | PASS |
| Lecture et écriture HDFS | PASS |
| Connectivité interne | PASS |
| Smoke Test V2 | 8/8 PASS |

### 14.1. Résultats de référence

![Synthèse de validation](figures/07_validation_summary.png)

*Figure 6 — Synthèse des contrôles fonctionnels et des scénarios de résilience.*

| Catégorie | Réussis | Échoués |
|---|---:|---:|
| Smoke Test V2 | 8 | 0 |
| Résilience automatisée | 5 | 0 |
| Total | 13 | 0 |

Ces résultats correspondent aux contrôles effectivement exécutés pendant la semaine 6.

Ils ne remplacent pas la validation collective du pipeline métier complet.

## 15. Synthèse des commandes

Toutes les commandes sont exécutées depuis la racine du repository.

| Opération | Commande |
|---|---|
| Installation | `infra\scripts\setup.bat` |
| Démarrage | `infra\scripts\start.bat` |
| Arrêt | `infra\scripts\stop.bat` |
| État des services | `infra\scripts\status.bat` |
| Validation fonctionnelle | `powershell -NoProfile -ExecutionPolicy Bypass -File infra\scripts\smoke_test.ps1` |
| Monitoring | `powershell -NoProfile -ExecutionPolicy Bypass -File infra\scripts\monitor.ps1` |
| Résilience | `powershell -NoProfile -ExecutionPolicy Bypass -File infra\scripts\resilience_test.ps1 -AllowDisruption` |
| Génération des figures | `python docs\week6\member1\scripts\generate_figures.py` |

## 16. Résolution des problèmes courants

| Problème | Action recommandée |
|---|---|
| Docker indisponible | Démarrer Docker Desktop et vérifier `docker info` |
| Fichier `.env` absent | Copier `.env.example` et compléter les variables |
| Configuration invalide | Exécuter `docker compose config --quiet` avec les paramètres du projet |
| Image Spark absente | Exécuter `setup.bat` |
| Conteneur Unhealthy | Consulter les journaux du service concerné |
| Spark Worker indisponible | Vérifier son état et procéder à une récupération ciblée |
| PostgreSQL inaccessible | Vérifier les identifiants, les ports et les journaux |
| HDFS en mode sécurisé | Vérifier les DataNodes et l'état du cluster |
| Espace disque insuffisant | Examiner `docker system df` sans supprimer les volumes |
| Erreur de génération des figures | Vérifier l'environnement Python et les fichiers de résultats |

Pour les procédures détaillées de diagnostic et de récupération, consulter le [Guide de récupération](recovery_guide.md).

## 17. Preuves expérimentales

Les principales preuves du déploiement et des validations sont disponibles dans les fichiers suivants :

- [Résultat du script setup](results/setup_test.txt)
- [Résultat du démarrage](results/startup_test.txt)
- [État des services](results/status_test.txt)
- [Résultats du Smoke Test V2](results/smoke_test_v2_results.csv)
- [Validation fonctionnelle finale](results/final_smoke_test.txt)
- [Synthèse des ressources](results/resource_summary.csv)
- [Campagne de monitoring](results/monitoring/20261128_124630/)
- [Résultats de résilience](results/resilience/20261128_141446/resilience_results.csv)
- [Codes de sortie des conteneurs](results/resilience/20261128_141446/shutdown_exit_codes.csv)

Les journaux et fichiers de preuves doivent être vérifiés avant publication afin d'exclure les informations sensibles.

## 18. Limites

La procédure a été validée sur l'environnement local du Membre 1 avec une image Spark personnalisée déjà présente.

Les éléments suivants restent à valider :

- Installation indépendante depuis un nouveau clone.
- Construction de l'image Spark dans un environnement vierge.
- Validation sur une autre machine.
- Validation collective du pipeline de bout en bout.
- Reprise Spark Streaming avec checkpoints.
- Résilience pendant des traitements actifs.
- Performances sous charge contrôlée.

Une validation indépendante reste nécessaire pour confirmer la reproductibilité complète du déploiement.

## 19. Documentation associée

- [Présentation du livrable Week 6](README.md)
- [Audit de l'infrastructure](infrastructure_audit.md)
- [Matrice des services](service_matrix.md)
- [Rapport de résilience](resilience_report.md)
- [Guide de récupération](recovery_guide.md)
- [Rapport final](final_report.md)

## 20. Conclusion

Ce guide centralise les procédures nécessaires à l'installation, au démarrage, à la supervision, à la validation et à l'arrêt contrôlé de l'infrastructure.

L'automatisation mise en place pendant la semaine 6 facilite l'administration des huit services Docker et réduit le nombre d'interventions manuelles.

Les huit contrôles fonctionnels et les cinq scénarios automatisés de résilience ont été réussis sur l'environnement local de référence.

L'infrastructure constitue ainsi une base opérationnelle et documentée pour l'intégration collective de la version candidate v0.9, sous réserve des validations complémentaires identifiées.

---

**Ijlal SELLAK**  
Membre 1 — Infrastructure & Orchestration  
Global Supply Chain Disruption Predictor — 2026
