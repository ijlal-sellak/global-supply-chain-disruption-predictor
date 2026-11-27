# Journal des commandes — 27 novembre 2026

Répertoire de travail : dépôt existant `global-supply-chain-week5`.
Le nom physique du dossier ne désigne pas la branche active : le travail
semaine 6 se déroule sur `feature/member2-week6`. PowerShell sous Windows.
Les accès au terminal ont nécessité l'exécution autorisée hors du sandbox
(erreur Windows 740 dans le sandbox). Aucun secret n'a été affiché.

## Audit, Git et environnement

```powershell
git branch --show-current
git status --short
git remote -v
git branch -a
git log --all --oneline --graph --decorate -16
git ls-remote --heads origin
git fetch --all --prune
# Premier fetch sans progression interrompu; nouvelle tentative bornée :
git -c http.lowSpeedLimit=1024 -c http.lowSpeedTime=45 fetch --depth=1 --prune --progress origin
git diff --stat feature/member2-week5 origin/feature/member2-week5 -- ingestion tests
git ls-tree -r --name-only origin/main
git ls-tree -r --name-only feature/member2-week5 ingestion tests
git show origin/feature/member2-week5:streaming/schema.py
git show origin/feature/member2-week5:streaming/transformations.py
git --version
python --version
docker version
docker compose version
Get-PSDrive -PSProvider FileSystem
git credential-manager github list
Start-Process -FilePath 'C:\Program Files\Docker\Docker\Docker Desktop.exe' -WindowStyle Hidden
docker --context desktop-linux ps -a
```

## Branche et reprise sélective

Après vérification de l'arbre propre :

```powershell
git switch -c feature/member2-week6 origin/main
git restore --source=feature/member2-week5 -- ingestion tests
git restore --source=origin/feature/member2-week5 -- ingestion/README.MD ingestion/docker-compose.kafka-test.yml ingestion/spark_contract_check.py
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD='1'
tmp/week5-venv/Scripts/python.exe -m pytest -v
```

Sortie de référence conservée dans `results/baseline_tests.txt`, 67 PASS.
Les copies de référence Spark sont extraites avec `git show`, sans
modification du dossier `streaming`.

## Dépendances, broker et premières vérifications

```powershell
tmp/week5-venv/Scripts/python.exe -m pip install matplotlib psutil
docker --context desktop-linux compose -f ingestion/docker-compose.week6.yml up -d
docker --context desktop-linux ps --filter name=member2-week6
tmp/week5-venv/Scripts/python.exe -m ingestion.benchmark --input ingestion/fixtures/week5/valid_100.jsonl --records 100 --run-id smoke-first --output tmp/member2/week6-smoke-first.json
tmp/week5-venv/Scripts/python.exe -m ingestion.benchmark --input ingestion/fixtures/week5/valid_100.jsonl --records 100 --run-id smoke-corrected --output tmp/member2/week6-smoke-corrected.json
tmp/week5-venv/Scripts/python.exe -m pytest -q
tmp/week5-venv/Scripts/python.exe -m ingestion.contract_week6 --output docs/week6/member2/results/spark_static_contract.json
```

Premier smoke : données livrées 100/100 mais échec du contrôle auxiliaire
de commit consommateur. Le banc utilise désormais une affectation explicite
et compare positions/offsets, sans commit de groupe artificiel. Smoke
corrigé PASS; ce warmup n'entre pas dans la comparaison des configurations.
Les erreurs de contrôle ne sont pas effacées des preuves historiques.

## Benchmarks et captures

Un vrai terminal PowerShell visible exécute `ingestion/week6_live_demo.ps1`.
Entrée réelle en lecture seule :
`C:\Users\sdour\Documents\global-supply-chain-team\ingestion\data\processed\events.csv`.
Commande effective appelée :

```powershell
tmp/week5-venv/Scripts/python.exe -m ingestion.benchmark_suite --input '<chemin du CSV préparé ci-dessus>' --screenshots
```

Le CSV est externe et n'est pas ajouté à Git. Deux répétitions, volumes
100/1000/10000/50000, trois profils. Chaque run a son JSON distinct;
la suite refuse de réutiliser un nom de fichier de run.
La capture utilise Windows `Graphics.CopyFromScreen`, jamais un rendu
de texte transformé en fausse capture.

Les validations finales, expériences de panne et opérations Git finales
sont détaillées dans le rapport et leurs sorties `results/`.

## Validations finales exécutées

```powershell
$env:WEEK6_KAFKA='1'
tmp/week5-venv/Scripts/python.exe -m pytest tests/test_week6_integration.py -v -s
tmp/week5-venv/Scripts/python.exe -m ingestion.resilience --execute-isolated-faults --screenshots
# Dans un processus distinct avec WEEK6_LOAD=1 et INGESTION_INPUT :
tmp/week5-venv/Scripts/python.exe -m pytest tests/test_week6_load.py -v -s
powershell -NoProfile -File ingestion/run_spark_week6.ps1
powershell -NoProfile -File ingestion/run_spark_week6.ps1 -DataInput '<CSV réel préparé>'
tmp/week5-venv/Scripts/python.exe -m pytest -q
tmp/week5-venv/Scripts/python.exe -m pip install 'reportlab>=4,<5' 'pillow==11.1.0' --timeout 120 --retries 3
tmp/week5-venv/Scripts/python.exe -m pip check
tmp/week5-venv/Scripts/python.exe -m ingestion.build_week6_report
git diff --check
```

Intégration : première tentative 1 FAIL / 3 PASS (propagation du topic),
preuve conservée dans `integration_first_attempt.txt`; après correction,
4 PASS. Charge supplémentaire : 1 PASS en 198,57 s. Unitaire : 90 PASS,
6 ignorés par choix explicite. Résilience : 3 scénarios PASS; le quatrième
scénario de rejeu est inclus dans les tests d'intégration. Spark : 100
événements synthétiques puis 100 commandes réelles interprétés en local.
Les codes de sortie des deux derniers contrôles sont dans
`additional_check_exit_codes.json` (0 / 0).

L'installation initiale ReportLab 5/Pillow 13 était incompatible avec
Streamlit hérité; elle a été remplacée dans le venv par ReportLab 4.5.1
et Pillow 11.1.0. Un téléchargement a expiré puis a réussi avec timeout
réseau accru et cache pip. `pip check` signale encore des dépendances ML
héritées non satisfaites; elles sont consignées dans
`environment_dependency_check.txt` et ne sont pas modifiées hors périmètre.

Les commandes d'authentification GitHub passent par Git Credential Manager
et l'API REST, car gh n'est pas installé. Le token reste en mémoire,
jamais affiché, écrit dans un fichier ou versionné. L'API indique main
non protégée; les endpoints de protection/rulesets renvoient 403, fonctionnalité
non disponible sur le plan du dépôt privé. Aucun contournement n'est utilisé.

Les sorties PowerShell sont archivées en UTF-8 avec fins de lignes LF et
espaces terminaux supprimés, sans modifier les résultats. Les PNG et PDF
sont marqués binaires dans les attributs Git de ce seul dossier documentaire,
afin de préserver leurs octets et d'éviter leur traitement comme texte.

## Livraison GitHub et contrôle complémentaire

La branche a été poussée sur origin; la PR fonctionnelle n°1 a été créée
via l'API GitHub puis fusionnée après deux checks `unit-contracts` réussis.
Commit de fusion : `52c51efd2f639a6b67e9cac528a6a77343d643db`.
La branche main locale a été avancée en fast-forward et vérifiée, puis
le travail documentaire a repris sur `feature/member2-week6`.

```powershell
git push -u origin feature/member2-week6
git fetch origin main --depth=20
git switch main
git merge --ff-only origin/main
git status --short
git switch feature/member2-week6
git merge --ff-only origin/main
$env:WEEK6_KAFKA='1'
$env:WEEK6_SAVE_RESTART_PROOF='docs/week6/member2/results/consumer_restart.json'
tmp/week5-venv/Scripts/python.exe -m pytest tests/test_week6_integration.py::test_consumer_close_reopen_committed_offset_recovery -v -s
```

Ce complément passe : 100 messages uniques reçus, offset de groupe enregistré
25 → 100, backlog 75 → 0, reprise et fermeture en 0,234 s. Il prouve une
fermeture/réouverture du client, en plus du test de pause de lecture.
Après retrait des variables opt-in, pytest donne 90 PASS / 7 SKIP en 6,29 s.
Le premier résultat unitaire est conservé dans `unit_tests_primary_validation.txt`.
Le reçu GitHub est dans `git_delivery.json`. Les trois captures supplémentaires
101/102/103 et ce test sont livrés par la PR complémentaire de validation.
