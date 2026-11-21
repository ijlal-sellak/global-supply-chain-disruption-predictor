# Semaine 5 — audit et blocages du Membre 2

Date : 21 novembre 2026.

## Résultat réel

La copie disponible est le squelette de semaine 1. Les étapes de fiabilisation
ne peuvent pas être réalisées en préservant un existant qui n'est pas présent.
Aucun script métier ni fichier d'un autre membre n'a été modifié.

## Audit et commandes

- `git branch --show-current` : initialement `feature/aya-week5`.
- `git status --short` : arbre propre avant intervention.
- `git branch -a` : branches locales `feature/aya-week5`, `main`, et `origin/main`.
- `git switch -c feature/member2-week5` : premier essai refusé par le bac à sable ;
  réussite après autorisation. Aucun changement de contenu à cette étape.
- `git branch --show-current` : `feature/member2-week5` confirmé.
- `git log --all --oneline -15` : quatre commits de semaine 1 ; HEAD `a2e432f`.
- `rg --files --hidden -g '!.git/**'` : README, illustration d'architecture,
  `.gitignore`, `.env.example` et fichiers `.gitkeep` uniquement.
- Lecture de README, `.gitignore`, `.env.example` : statut annoncé semaine 1.
- Inspection des dossiers ingestion, streaming, infra et docs de la copie
  parente : également des dossiers de squelette, sans implémentation.
- `git ls-remote --heads origin` : échec réseau dans le bac à sable, puis lecture
  autorisée réussie : seule branche distante `main`, commit
  `a2e432f6cc43b6c4fbf8eded0b8bb55eeadd911f`.
- `docker --version` : Docker 28.3.2, build 578ccf6 ; avertissement d'accès au
  fichier de configuration dans le bac à sable.
- `docker ps` : accès au daemon refusé dans le bac à sable ; nouvelle tentative
  autorisée sans réponse exploitable au moment de cet audit.
- `python --version` et `py --version` : exécution refusée dans le bac à sable.
  Cela ne démontre pas une absence de Python sur la machine.

## Statut par étape

| Étape | Résultat |
| --- | --- |
| A — Audit | Effectué sur les fichiers et références disponibles |
| B — Contrat | Document de blocage créé ; aucun schéma certifié |
| C — Validation | Bloquée : schéma et données absents |
| D — Producteur | Bloquée : producer.py et options antérieures absents |
| E — Échantillons et tests | Non exécutés ; aucun PASS/FAIL revendiqué |
| F — Kafka | Non validée ; aucun message publié ou consommé |
| G — Documentation | Présent rapport et état du contrat créés |
| H — Git | Branche dédiée créée ; contrôles et commit consignés dans le compte rendu final |

## Intégration avec le Membre 3

Récupérer son schéma Spark, les options de lecture JSON, les formats de dates,
le topic consommé et la granularité des clés. Récupérer également
`prepare_data.py`, `producer.py`, `consumer_check.py`, les requirements,
la configuration Docker et un échantillon DataCo anonymisé avec son en-tête.
Leur absence empêche de vérifier toute compatibilité.

Une fois ces éléments disponibles : spécifier le contrat constaté, implémenter
les rejets précis, tester la stabilité des IDs et le dry-run, puis publier
100 événements distincts sur `supply_chain_week5_test` uniquement. Comparer
les IDs attendus et reçus en conservant les offsets de départ/fin et les
compteurs d'accusés de réception. Aucune de ces mesures n'a encore été réalisée.

## Preuves pour le rapport

Ce document consigne les commandes et leurs résultats réels. Il ne constitue
pas une capture d'écran. Aucun outil de capture du terminal n'est disponible
dans cette session ; aucune image reconstituée n'est présentée comme une capture.
Les sorties terminal de la conversation peuvent être capturées manuellement.

## Préservation

Aucun fichier existant écrasé ou supprimé. Aucun changement à Spark, HDFS,
PostgreSQL ou Dashboard. Aucun topic modifié. Aucun merge, reset, clean ou PR.
Aucun secret, fichier `.env` ou donnée brute ajouté.
