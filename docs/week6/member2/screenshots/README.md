# Captures Windows authentiques

Toutes les images de ce dossier proviennent du vrai bureau Windows,
capturé par `ingestion/capture_week6.ps1` avec `Graphics.CopyFromScreen`.
Un terminal PowerShell visible exécute les commandes, puis la capture
photographie l'écran. Aucun journal n'est dessiné dans une fausse console.
Les graphiques calculés sont rangés séparément dans `../figures/`.

|Image ou famille|Interprétation|
|---|---|
|01_audit_baseline.png|Branche, historique, broker isolé et 67 tests historiques PASS|
|baseline-*, reliability-*, throughput-*|Captures pendant les 24 runs réels; viewport parfois partiellement défilé|
|results_1000.png|Lecture explicite dans PowerShell des six résultats réels à 1 000 événements|
|results_10000.png|Lecture des six résultats à 10 000 événements|
|results_50000.png|Lecture des six résultats à 50 000 événements et comparaison des latences|
|80_integration_dlq_replay.png|Fin des tests réels Kafka, DLQ et rejeu|
|unavailable_at_start-*-broker_stopped.png|État réel du broker arrêté avant création du producteur|
|unavailable_at_start-*-broker_restart.png|Demande de redémarrage et logs de connexion|
|interrupted_during_send-*|Interruption pendant publication puis reprise|
|consumer_paused-*-completed.png|Rattrapage du lot après pause de lecture|
|85_resilience_summary.png|Fin des scénarios de résilience|
|99_final_tests.png|90 tests PASS, 6 tests lourds désactivés par défaut|
|101_consumer_restart.png|Fermeture/réouverture réelle du client consommateur et reprise depuis l'offset enregistré|
|102_final_tests.png|Validation unitaire après ajout du test de redémarrage du consommateur|
|103_github_primary_merge.png|Réponse réelle de l'API GitHub confirmant la fusion fonctionnelle et ses checks|
|desktop_probe.png|Vérification initiale de l'accès au bureau; contexte VS Code historique, pas une preuve de benchmark|

Les captures `results_*` montrent **la lecture de résultats déjà mesurés**,
pas une nouvelle exécution des benchmarks. Les JSON complets constituent
la preuve exhaustive lorsque des lignes dépassent la fenêtre d'une capture.
Les captures ne démontrent pas un déploiement complet Kafka–Spark–HDFS.

La date/heure et le nom des runs sont visibles dans les résultats associés.
Le manifeste `../results/evidence_manifest.json` fournit les empreintes
SHA-256 des preuves disponibles au moment de sa génération.
Les PNG/PDF sont hachés octet pour octet; les textes sont hachés après
normalisation CRLF vers LF (`hash_mode: utf8-lf`) pour rester vérifiables
après un clone Windows ou Linux.

`104_team_integration.png` : capture du terminal lisant le resultat reel des 95 tests apres integration du depot collectif et executant le controle du diff.
