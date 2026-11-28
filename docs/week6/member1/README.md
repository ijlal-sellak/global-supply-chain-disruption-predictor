

\# Week 6 — Infrastructure \& Orchestration



\## Global Supply Chain Disruption Predictor



\*\*Responsable :\*\* Ijlal SELLAK — Membre 1  

\*\*Période :\*\* 23–29 novembre 2026  

\*\*Branche :\*\* feature/member1-week6  

\*\*Version cible du projet :\*\* v0.9



\## 1. Objectifs



Cette sixième semaine est consacrée à la consolidation,

à l'automatisation et à la validation de la résilience

de l'infrastructure Big Data.



Les objectifs principaux sont :



\- Garantir la disponibilité des huit services Docker.

\- Automatiser l'installation, le démarrage et l'arrêt.

\- Améliorer les mécanismes de contrôle de santé.

\- Automatiser la supervision des ressources.

\- Vérifier la persistance des données.

\- Corriger les arrêts forcés des services Hadoop et Spark.

\- Fournir des procédures de déploiement et de récupération

&#x20; reproductibles.



\## 2. Infrastructure



L'infrastructure repose sur huit services conteneurisés :



\- HDFS NameNode

\- HDFS DataNode 1

\- HDFS DataNode 2

\- Kafka

\- Spark Master

\- Spark Worker 1

\- Spark Worker 2

\- PostgreSQL



Les services communiquent à travers un réseau Docker

commun et utilisent des volumes persistants pour

les composants nécessitant un stockage durable.



\## 3. Scripts développés



| Script | Fonction |

|---|---|

| setup.bat | Installation et préparation |

| start.bat | Démarrage de l'infrastructure |

| stop.bat | Arrêt contrôlé |

| status.bat | Consultation de l'état des services |

| smoke\_test.ps1 | Validation autonome des composants |

| monitor.ps1 | Collecte des métriques et journaux |

| resilience\_test.ps1 | Tests automatisés de résilience |



Les scripts sont disponibles dans `infra/scripts/`.



\## 4. Résultats obtenus



| Indicateur | Résultat |

|---|---|

| Services opérationnels | 8/8 |

| Smoke Test V2 | 8/8 PASS |

| Tests automatisés de résilience | 5/5 PASS |

| Spark Workers actifs | 2 |

| Ressources Spark | 2 cores / 2048 MiB |

| Arrêts forcés avant correction | 6 |

| Arrêts forcés après correction | 0 |

| Durée d'arrêt automatisé | 14.29 secondes |

| Durée de redémarrage automatisé | 132.47 secondes |

| Blocs HDFS corrompus ou manquants | 0 |

| Persistance Kafka | PASS |

| Persistance PostgreSQL | PASS |



\## 5. Scénarios de résilience



| ID | Scénario | Durée | Statut |

|---|---|---|---|

| R01 | Persistance Kafka | 57.73 s | PASS |

| R02 | Persistance PostgreSQL | 19.33 s | PASS |

| R03 | Récupération Spark Worker | 25.18 s | PASS |

| R04 | Arrêt et récupération globale | 179.49 s | PASS |

| R05 | Configuration invalide | 0.75 s | PASS |

| R06 | Reprise Streaming avec checkpoint | - | Pending |



Les cinq scénarios automatisés ont été exécutés

avec succès le 28 novembre 2026.



\## 6. Documentation



\- \[Audit de l'infrastructure](infrastructure\_audit.md)

\- \[Matrice des services](service\_matrix.md)

\- \[Guide de déploiement](deployment\_guide.md)

\- \[Rapport de résilience](resilience\_report.md)

\- \[Guide de récupération](recovery\_guide.md)

\- \[Rapport final](final\_report.md)



\## 7. Preuves expérimentales



Les résultats des tests sont disponibles dans

le dossier `results/`.



\### Monitoring



`results/monitoring/20261128\_124630/`



\### Résilience automatisée



`results/resilience/20261128\_141446/`



Les preuves comprennent les rapports CSV,

les mesures de durée, les états des services,

les codes de sortie et les comparaisons

des données avant et après redémarrage.



\## 8. Sécurité et précautions



\- Le fichier .env est exclu du versionnement.

\- Les sauvegardes locales ne sont pas publiées.

\- Les volumes persistants sont conservés.

\- Les tests de résilience nécessitent une

&#x20; autorisation explicite.

\- Les données de test sont isolées des données métier.

\- Les journaux doivent être vérifiés avant publication.



\## 9. Limites et travaux restants



\- Validation indépendante depuis un nouveau clone.

\- Validation collective du pipeline de bout en bout.

\- Reprise du streaming avec les checkpoints.

\- Résilience pendant des traitements actifs.



Les résultats actuels démontrent la résilience

de l'infrastructure locale au repos, avec des

données de test contrôlées.



\## 10. Conclusion



La semaine 6 a permis de consolider l'infrastructure,

d'automatiser les opérations essentielles et de

corriger les problèmes d'arrêt forcé.



Les cinq scénarios automatisés de résilience et

les huit tests de validation sont réussis.



L'infrastructure constitue ainsi une base

opérationnelle pour l'intégration collective

de la version candidate v0.9.



