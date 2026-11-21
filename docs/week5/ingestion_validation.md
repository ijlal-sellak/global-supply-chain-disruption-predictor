# Semaine 5 — intégration et validation du Membre 2

## Validation Kafka réelle — blocage levé le 21 novembre 2026

**PASS** à 14:06 UTC : 100 événements publiés avec accusés de réception et
100 messages relus sur `supply_chain_week5_test`, broker `127.0.0.1:19092`.
Les IDs attendus correspondent exactement aux IDs reçus : 100 distincts,
0 manquant, 0 intrus, 0 doublon. Partition 0 : offset initial 0, offset final
exclusif 100, messages reçus aux offsets 0 à 99. Aucune erreur de schéma,
d'offset, d'enqueue ou de livraison ; aucun message en attente au flush.

Preuve complète : [kafka_real_result.json](evidence/kafka_real_result.json).
Commande et sorties réelles : [23_kafka_real_integration.json](evidence/23_kafka_real_integration.json).

Le moteur Docker a fini par répondre via le contexte explicite `desktop-linux`.
Le conteneur isolé existant `aya-week4-kafka-kafka-1` était arrêté (code 255) ;
seul ce conteneur a été démarré avec `docker --context desktop-linux start`.
Sa sonde a retourné `running healthy`. Aucun redémarrage global de Docker/WSL,
aucune suppression de conteneur ou de topic, aucun changement des services de
l'équipe. Le broker est laissé en marche pour consultation des résultats.

Un avertissement transitoire `Coordinator load in progress` a été émis pendant
l'acquisition du PID d'idempotence ; le client a réessayé automatiquement et
toutes les publications ont été confirmées. Le compteur local `retries=0`
concerne seulement la file d'enqueue, pas ces retries réseau internes.

```powershell
docker --context desktop-linux start aya-week4-kafka-kafka-1
docker --context desktop-linux inspect --format '{{.State.Status}} {{.State.Health.Status}}' aya-week4-kafka-kafka-1
python -m ingestion.week5_integration --bootstrap-servers 127.0.0.1:19092 --timeout 30 --output docs/week5/evidence/kafka_real_result.json
```

Cette commande a été exécutée avec `tmp/week5-venv/Scripts/python.exe`. Pour une
nouvelle exécution, choisir un nouveau chemin `--output`. Le test prend les
offsets courants avant publication et ne supprime pas les messages précédents.
Les données de test sont synthétiques, le transport Kafka est réel. Cette preuve
ne constitue pas un test Spark/HDFS/PostgreSQL/Dashboard, hors du périmètre demandé.
Les blocages ci-dessous sont conservés comme historique des premières tentatives.

## Rectification de l'audit initial

La recherche élargie a retrouvé `C:/Users/sdour/Documents/global-supply-chain-team`,
au commit `ffab115544ab011ad086d3f7e403722943dc2099`. Le blocage initial relatif aux
scripts absents est levé. Le texte initial est conservé en fin de document à titre
historique ; les résultats ci-dessous décrivent le travail achevé dans la branche
`feature/member2-week5`.

## Préservation et provenance

La copie de semaine 4 n'a pas été modifiée. Import sélectif dans cette branche des
scripts du Membre 2, du schéma JSON, des requirements, des fixtures et des tests
de semaine 4. Aucun merge ni import des fichiers de Spark, infra, HDFS, ML,
PostgreSQL ou Dashboard. Le schéma JSON, la préparation et les tests antérieurs
sont conservés à l'identique. Les empreintes de référence sont dans
`evidence/source_audit.json`. Le CSV préparé de 10,6 Mo est lu à sa source ; il
n'est pas copié ni ajouté à Git. Aucun `.env` ni secret ajouté.

## Changements fonctionnels

- `contract.py` : motifs précis pour les champs manquants, cohérence des dates et
  des délais, sans changement de noms/types du payload historique.
- `validate_events.py` : lecture CSV/JSONL, rejets par ligne, doublons exacts ou
  conflictuels, fichiers acceptés/rejetés distincts. Refus d'écraser les sorties.
- `producer.py` : CSV historique et JSONL strict, `--deduplicate` optionnel,
  vérification du nombre d'accusés de réception. Conservation des retries,
  backoff, idempotence, `acks=all`, arrêt signal/fichier et flush borné.
- `week5_samples.py` : 100 événements synthétiques distincts, six invalides et
  trois lignes pour les doublons, graine 42. Aucune donnée personnelle.
- `week5_integration.py` : topic de test imposé, offsets de départ/fin, comparaison
  des IDs attendus/reçus, doublons, pertes, intrus, clés et schéma. Aucun arrêt,
  redémarrage, suppression de topic ou changement de configuration du cluster.
- `week5_audit.py` : audit en lecture seule du CSV préparé et comparaison statique
  des types Spark. `week5_evidence.py` : commandes, sorties, codes et captures.
- `tests/test_ingestion_week5.py` complète les tests de semaine 4 inchangés.

Les options `--input`, `--topic`, `--broker`/`--bootstrap-servers`,
`--limit`/`--max-events`, `--rate`, `--dry-run`, `--retries`, `--backoff`,
`--delivery-timeout`, `--rejects`, `--stats`, `--stop-file` sont conservées.
`--seed` appartient au générateur de fixtures : le producteur ne fait aucune
sélection aléatoire. `--limit 0` ne traite rien ; la limite compte les rejets.

## Résultats réellement obtenus

| Vérification | Résultat |
| --- | --- |
| Pytest semaine 4 + semaine 5 | PASS : 67 tests, 15,08 s |
| CSV préparé historique | PASS : 65 752 lus et acceptés, 0 rejet |
| Compatibilité statique Spark | PASS : 16 champs, aucun écart |
| Fixtures valides | PASS : 100 acceptés, IDs distincts |
| Fixtures invalides | PASS : 6/6 rejetés ; code 1 attendu |
| Doublons | PASS : 1 accepté, 2 rejetés (exact et conflit) |
| Dry-run JSONL | PASS : 100 validés, 0 publication, 0 rejet |
| Docker, première tentative | BLOQUÉ initialement, puis moteur accessible et broker de test healthy |
| Kafka, première tentative | Échec initial sur :19092 et :9094 ; voir les preuves conservées |
| Kafka réel, validation finale | PASS sur :19092 : 100 confirmés, 100 reçus, offsets 0–99, aucune anomalie |
| Revue Git et préservation | PASS : périmètre Membre 2, empreintes source inchangées, aucun secret détecté ni fichier > 1 Mo |

Lors des premières tentatives, la publication réelle n'avait pas démarré. La
validation finale en tête de ce rapport lève ce blocage avec de nouvelles preuves,
sans remplacer les anciens journaux. Les résultats des semaines précédentes ne
sont pas présentés comme des résultats de cette exécution.

## Commandes reproductibles

Depuis la racine, avec Python et les dépendances d'ingestion installés :

```powershell
python -m pip install -r ingestion/requirements-dev.txt
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD = '1'
python -m pytest -q tests
python -m ingestion.week5_samples --output tmp/week5/new-fixtures --seed 42
python -m ingestion.validate_events --input ingestion/fixtures/week5/valid_100.jsonl --accepted tmp/week5/new-accepted.jsonl --rejected tmp/week5/new-rejected.jsonl
python -m ingestion.producer --input ingestion/fixtures/week5/valid_100.jsonl --dry-run --rate 0 --deduplicate --max-events 100
python -m ingestion.week5_integration --bootstrap-servers 127.0.0.1:19092 --input ingestion/fixtures/week5/valid_100.jsonl --output tmp/week5/new-kafka-result.json
git diff --check
```

Ne pas lancer l'ancien test semaine 4 qui arrête/redémarre son broker : la suite
semaine 5 ne touche pas au cycle de vie des services. Choisir des chemins de sortie
nouveaux à chaque validation/intégration afin de conserver les preuves précédentes.

L'exécution présente utilise Python 3.12 et `tmp/week5-venv`, créé avec
`--system-site-packages`, sans modifier l'installation globale. Installation locale
de pytest 8.4.2 et confluent-kafka 2.16.2 ; les dépendances pandas/jsonschema déjà
présentes sont réutilisées. Un premier téléchargement a expiré, puis la reprise
avec `pip --timeout 120` a réussi. Les commandes exactes exécutées et leurs sorties
figurent dans les fichiers JSON numérotés d'`evidence/`.

## Intégration Membre 3 et limites

Schéma et transformations Spark inspectés à la source, sans modification. Le topic
de production reste `supply_chain_events`, le broker Docker interne `kafka:9092`,
et le port hôte de la configuration d'équipe `9094`. Le broker de test semaine 4
est configuré sur `19092`. Les conversions de timestamps et le filtrage des IDs
attendus par Spark sont conservés. Aucun test Spark/HDFS/PostgreSQL/Dashboard réel
n'a été lancé. La comparaison AST n'est pas une preuve d'intégration runtime.

Déduplication en mémoire uniquement, pas de checkpoint producteur. Le rejeu après
redémarrage peut republier les mêmes IDs. Un producteur concurrent sur le topic
de test fait échouer la comparaison des offsets/IDs, sans suppression de ses
messages. Les fixtures synthétiques ne remplacent pas un nouveau contrôle du
CSV brut DataCo (absent localement).

## Captures pour le rapport

L'[index des preuves](evidence/README.md) relie chaque étape à sa capture et sa
sortie structurée. Les fichiers `evidence/01_*.json` à `evidence/14_*.json` enregistrent les étapes
observées. Les pages HTML correspondantes affichent ces sorties sans les inventer.
Leurs captures PNG sont produites par Edge headless : captures des documents de
preuve, pas photographies du terminal. `week5_evidence --render` prépare les pages
et `week5_evidence --capture` capture celles qui n'ont pas déjà de PNG.

## Livraison Git

Commit d'implémentation : `e257452d44bbeda448888e2ad472ce979ea69971`, poussé avec
succès vers `origin/feature/member2-week5`. Les preuves 13 et 14 enregistrent ce
commit et ce push. Un commit documentaire suivant ajoute ces dernières captures.
Branche `main` inchangée, aucune fusion ni Pull Request créée.

---

## Historique : premier audit limité au squelette (constat dépassé)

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
