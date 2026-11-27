"""Build the French report and figures solely from saved experimental evidence."""
from datetime import datetime, timezone
from html import escape
import json
from pathlib import Path
from statistics import mean
import subprocess

ROOT = Path('docs/week6/member2')
RESULTS = ROOT / 'results'


def read_text(path):
    data = Path(path).read_bytes()
    return data.decode('utf-16') if data.startswith((b'\xff\xfe', b'\xfe\xff')) else data.decode('utf-8-sig')


def test_summary(filename):
    path = RESULTS / filename
    if not path.exists():
        return 'Non exécuté ou preuve absente'
    lines = [line for line in read_text(path).splitlines() if ' passed' in line or ' failed' in line or ' skipped' in line]
    return lines[-1].strip('= ') if lines else 'Voir le journal; aucun bilan pytest détecté'


def table(rows, headers):
    return '\n'.join(['|' + '|'.join(headers) + '|', '|' + '|'.join(['---'] * len(headers)) + '|'] +
                     ['|' + '|'.join(str(v) for v in row) + '|' for row in rows])


def pdf(markdown):
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Preformatted, Image, PageBreak
    from reportlab.lib.styles import getSampleStyleSheet
    from reportlab.lib.pagesizes import A4
    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.ttfonts import TTFont
    styles = getSampleStyleSheet()
    font = Path('C:/Windows/Fonts/arial.ttf')
    if font.exists():
        pdfmetrics.registerFont(TTFont('ReportArial', str(font)))
        for name in ('Normal', 'Title', 'Heading1', 'Heading2', 'Code'):
            styles[name].fontName = 'ReportArial'
    styles['Normal'].fontSize = 9
    styles['Normal'].leading = 13
    styles['Code'].fontSize = 7
    story = []
    in_code = False
    for line in markdown.splitlines():
        if line.startswith('```'):
            in_code = not in_code
            continue
        if not line.strip():
            story.append(Spacer(1, 5)); continue
        style = styles['Code'] if in_code or line.startswith('|') else styles['Heading2'] if line.startswith('## ') else styles['Title'] if line.startswith('# ') else styles['Normal']
        content = line.lstrip('# ') if line.startswith('#') else line
        story.append(Paragraph(escape(content), style))
    for figure in sorted((ROOT / 'figures').glob('*.png')):
        story.extend([PageBreak(), Paragraph(escape(figure.name), styles['Heading2']), Image(str(figure), width=490, height=290)])
    doc = SimpleDocTemplate(str(ROOT / '07_final_report.pdf'), pagesize=A4,
                           title='Livrable Semaine 6 — Membre 2', author='Aya Sdour')
    doc.build(story)


def main():
    from ingestion.benchmark_suite import figures
    figures(RESULTS)
    runs = json.loads((RESULTS / 'benchmark_results.json').read_text(encoding='utf-8'))
    resilience_path = RESULTS / 'resilience_results.json'
    resilience = json.loads(resilience_path.read_text(encoding='utf-8')) if resilience_path.exists() else []
    profiles = ['baseline', 'reliability', 'throughput']
    volumes = sorted({r['volume'] for r in runs})
    rows = []
    for volume in volumes:
        for profile in profiles:
            selected = [r for r in runs if r['volume'] == volume and r['profile'] == profile]
            if not selected:
                continue
            rows.append([profile, volume, len(selected), round(mean(r['throughput_per_second'] for r in selected), 2),
                         round(mean(r['ack_latency']['p95_ms'] for r in selected), 2),
                         round(mean(r['end_to_end_latency']['p95_ms'] for r in selected), 2),
                         round(mean(r['end_to_end_latency']['p99_ms'] for r in selected), 2),
                         sum(r['missing'] for r in selected), sum(r['duplicates'] for r in selected)])
    metrics = table(rows, ['Profil', 'Volume', 'Répétitions', 'Débit moyen e/s', 'P95 ACK ms', 'P95 E2E ms', 'P99 E2E ms', 'Manquants', 'Doublons'])
    largest = max(volumes)
    eligible = [p for p in profiles if all(r['status'] == 'passed' for r in runs if r['profile'] == p)]
    chosen = max(eligible, key=lambda p: mean(r['throughput_per_second'] for r in runs if r['profile'] == p and r['volume'] == largest)) if eligible else 'aucun profil validé'
    total = sum(r['acknowledged'] for r in runs)
    passed = sum(r['status'] == 'passed' for r in runs)
    selection = (f'Configuration retenue pour ces charges locales : **{chosen}**, selon le débit moyen à {largest:,} événements '
                 'parmi les profils sans échec. Le profil est demandé explicitement via `--profile`; le défaut historique baseline '
                 'reste inchangé pour éviter une modification silencieuse des usages existants. Ce choix ne prouve pas une supériorité '
                 'universelle et devra être réévalué sur le cluster collectif.')
    method = ('Chaque volume reprend les premières commandes distinctes du même CSV DataCo préparé (65 752 lignes). '
              'Les 3 profils tournent séquentiellement, avec 2 répétitions et rotation de leur ordre à la deuxième série. '
              'Prévalidation avant chronométrage; lectures CSV, validation producteur, JSON, réseau, validation consommateur '
              'et fermeture sont incluses dans le débit bout-en-bout. Les consommateurs sont affectés à la partition 0 depuis '
              'le watermark initial; aucun ancien message ne compte dans le run. Broker local unique, réplication 1. '
              'Les autres applications de la machine restent actives : il ne s’agit pas d’un environnement matériel dédié. '
              'Moyennes des P95/P99 de chaque run, et non percentiles globaux des échantillons réunis.')
    definitions = ('ACK : durée monotone entre appel de publication et callback de livraison. E2E : différence entre '
                   'sent_ns dans les headers et réception, horloge système commune. La date historique DataCo est exclue. '
                   'Le callback ACK dépend aussi de la fréquence de poll. Le lag du benchmark est high-watermark moins '
                   'position lue, pas un offset de groupe validé. CPU/RAM = processus Python producteur + consommateur '
                   '+ validation, pas le conteneur Kafka; les statistiques CPU peuvent dépasser 100 % sur plusieurs cœurs. '
                   'Retries locaux de file et txretries librdkafka échantillonnés sont séparés; zéro txretries ne veut '
                   'pas dire zéro reconnexion. Les petits runs peuvent finir avant une dernière remontée statistique.')
    benchmarks = '# Benchmarks Kafka réels\n\n' + method + '\n\n' + definitions + '\n\n' + metrics + '\n\n' + f'{passed}/{len(runs)} runs PASS, {total:,} acquittements cumulés. Les mêmes IDs sont rejoués entre runs, sans les présenter comme de nouvelles commandes uniques.\n'
    (ROOT / '03_kafka_benchmarks.md').write_text(benchmarks, encoding='utf-8')
    optimization = '# Configuration et optimisation\n\n' + table([
        ['A baseline', 'all / true', 'défauts librdkafka', 'configuration semaine 5'],
        ['B reliability', 'all / true', 'in-flight 1, linger 5 ms', 'sérialisation des requêtes'],
        ['C throughput', 'all / true', 'in-flight 5, linger 20 ms, batch 131072, lz4', 'batching et compression']],
        ['Profil', 'acks / idempotence', 'Différences explicites', 'But']) + '\n\n' + selection + '\n\n' + metrics
    optimization += ('\n\nLes trois profils sont acceptés par confluent-kafka 2.16.2 et exécutés réellement. Le timeout '
                     'de livraison des benchmarks est uniformément 60 s (contre 30 s par défaut CLI), afin que '
                     'la comparaison ne favorise pas un profil. Le plafond de retry local reste distinct des retries '
                     'réseau internes. `acks=all` sur un seul broker n’offre pas la tolérance à la perte d’un nœud '
                     'd’un cluster répliqué. Référence des paramètres : '
                     '[configuration officielle librdkafka](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md).\n')
    (ROOT / '06_optimization_analysis.md').write_text(optimization, encoding='utf-8')
    fault_table = table([[r['scenario'], r['acknowledged'], r['consumed'], r['missing'], r['duplicates'],
                          r['enqueue_retries'], r['network_retries_sampled'], r['lag_peak'], r['lag_final'],
                          round(r['recovery_upper_bound_seconds'], 2) if r.get('recovery_upper_bound_seconds') is not None else 'n/a', r['status']]
                         for r in resilience], ['Scénario', 'ACK', 'Lus', 'Manquants', 'Doublons', 'Retry file', 'Retry réseau échant.', 'Lag max', 'Lag final', 'Borne reprise s', 'Statut'])
    fault_text = ('# Résilience contrôlée\n\nLe script vérifie le nom et le label Compose du seul conteneur '
                  '`member2-week6-kafka` avant chaque arrêt/redémarrage. Aucun autre service n’est arrêté. '
                  'Le timeout producteur est 90 s pour permettre la panne temporaire. Le scénario de démarrage '
                  'arrête le broker avant la création du producteur; le scénario en cours envoie à 10 événements/s; '
                  'le lecteur suspendu attend 5 secondes.\n\n' + fault_table + '\n\n'
                  'La borne de récupération est mesurée entre la demande de redémarrage et le bilan après consommation '
                  'et capture; elle inclut l’observation, ce n’est pas un RTO serveur précis. Les échantillons de lag '
                  'absents pendant une panne restent absents, jamais remplacés par un zéro inventé. '
                  'Le rejeu est vérifié séparément dans integration_tests.txt : Kafka accepte un même lot dans deux '
                  'exécutions, la déduplication applicative est limitée à son état en mémoire. Aucun exactly-once annoncé.\n')
    fault_text += '\n' + table([[r['scenario'],
        round(r['fault_timeline'][1]['epoch'] - r['fault_timeline'][0]['epoch'], 2) if len(r['fault_timeline']) >= 2 else 'n/a',
        r['producer']['kafka_errors'], r['producer']['broker_connects']]
        for r in resilience], ['Scénario', 'Arrêt → demande redémarrage s', 'Erreurs Kafka observées', 'Connexions échantillonnées'])
    fault_text += ('\n\nLe délai configuré de pause ne décrit pas toute la durée de panne : commandes Docker, '
                   'captures et disponibilité du broker ajoutent du temps. Les zéro retries affichés sont les '
                   'compteurs de file locale et de réémission réseau échantillonnés, pas une absence de tentatives '
                   'de connexion. Les erreurs et reconnexions restent visibles dans les journaux.\n')
    restart_file = RESULTS / 'consumer_restart.json'
    if restart_file.exists():
        restart = json.loads(restart_file.read_text(encoding='utf-8'))
        fault_text += (f"\n\nComplément : fermeture réelle du client consommateur après 25 lectures et commit, publication "
                       f"avec ce client fermé, puis création d'une nouvelle instance dans le même groupe Kafka. "
                       f"{restart['consumed']} messages lus, {restart['unique']} IDs uniques, "
                       f"offset enregistré {restart['committed_before']} → {restart['committed_after']}, "
                       f"lag du groupe {restart['lag_while_closed']} → {restart['lag_after_recovery']}, "
                       f"rattrapage et fermeture en {restart['recovery_seconds']:.3f} s. "
                       f"Statut : {restart['status']}. Preuves : results/consumer_restart.json et consumer_restart_test.txt.\n")
    (ROOT / '04_resilience_analysis.md').write_text(fault_text, encoding='utf-8')
    tests = table([[name, test_summary(name)] for name in ('baseline_tests.txt', 'unit_tests.txt', 'integration_tests.txt', 'consumer_restart_test.txt', 'load_tests.txt')], ['Preuve', 'Résultat'])
    tests += '\n\nRésilience : ' + (f"{sum(r['status']=='passed' for r in resilience)}/{len(resilience)} scénarios PASS" if resilience else 'preuve absente')
    runtime_file = RESULTS / 'spark_runtime_contract.json'
    if runtime_file.exists():
        runtime = json.loads(runtime_file.read_text(encoding='utf-8')).get('runtime', {})
        tests += f"\n\nPySpark runtime : {runtime.get('status')}, {runtime.get('rows')} lignes, version {runtime.get('spark_version')}."
    (RESULTS / 'final_test_summary.md').write_text('# Résumé des validations\n\n' + tests, encoding='utf-8')
    git_text = 'Branche feature/member2-week6, commits progressifs. Voir results/git_delivery.json pour le reçu de livraison vérifié.'
    receipt_file = RESULTS / 'git_delivery.json'
    if receipt_file.exists():
        receipt = json.loads(receipt_file.read_text(encoding='utf-8'))
        git_text = (f"Branche `feature/member2-week6`. [Pull Request fonctionnelle #{receipt['number']}]({receipt['pull_request']}) "
                    f"fusionnée : **{receipt['merged']}**, le {receipt['merged_at']}. Commit de fusion "
                    f"`{receipt['merge_commit']}`, vérifié sur main locale (`{receipt['local_main_verified']}`). "
                    f"La CI GitHub a validé le SHA `{receipt['implementation_head']}`. "
                    "Les preuves de ce contrôle sont dans results/git_delivery.json et screenshots/103_github_primary_merge.png. "
                    "Le contrôle complémentaire de fermeture/réouverture du consommateur et ce reçu sont publiés dans "
                    "une PR de validation distincte, sans modification de la logique de production. La branche distante est conservée.")
    sections = [
      ('Résumé exécutif', f'{passed}/{len(runs)} benchmarks réussis, {total:,} publications acquittées cumulées. Le producteur existant est instrumenté, une DLQ durable est ajoutée, les contrôles de contrat et de reprise sont automatisés. Les résultats sont mesurés localement; les limites collectives restent explicites.'),
      ('Contexte du projet', 'Global Supply Chain Disruption Predictor : ingestion DataCo vers Kafka puis Spark, stockage et exploitation analytique. Cette livraison couvre seulement la responsabilité de Aya Sdour, Membre 2.'),
      ('Objectifs de la semaine 6', 'Industrialiser sans réécrire : augmenter les volumes vérifiés, distinguer ACK et consommation, mesurer les latences, tester les pannes et isoler les données invalides. Préparer une intégration Git contrôlée et une démonstration reproductible.'),
      ('Réutilisation des acquis', 'Préparation DataCo, contrat JSON 1.0, identifiant stable, validation de dates/domaines, déduplication par run, retries de file, arrêts propres et 67 tests historiques conservés. Les commandes sont les 65 752 commandes préparées historiquement, pas un nouveau dataset métier.'),
      ('Audit du repository', read_text(ROOT / '01_repository_audit.md')),
      ('Environnement technique', 'Windows, Python 3.12, Docker Desktop Linux, Apache Kafka 4.4.0, confluent-kafka 2.16.2. Broker isolé 127.0.0.1:29092, un nœud et une partition par topic. Environnement Python historique réutilisé; les versions exactes sont enregistrées dans results/environment.json. Les services tiers présents sont laissés actifs.'),
      ('Architecture de l’ingestion', '```mermaid\nflowchart LR\n  DataCo[CSV préparé] --> Validation\n  Validation --> Producer[producer.py existant]\n  Producer --> Kafka[Kafka isolé semaine 6]\n  Kafka --> Check[Consommateur de contrôle]\n  Validation --> DLQ[Journal durable puis DLQ]\n  Producer --> Metrics[ACK et statistiques]\n  Check --> Metrics\n```'),
      ('Méthodologie des benchmarks', method + '\n\n' + definitions),
      ('Résultats expérimentaux', metrics + '\n\n![Débits mesurés](figures/throughput_comparison.png)\n\n![Latences P95 et P99](figures/latency_comparison.png)\n\n![Taux de non-livraison](figures/error_rate_comparison.png)'),
      ('Comparaison des configurations Kafka', selection),
      ('Analyse de la latence et du débit', 'Le débit observé inclut la validation Python des deux côtés. Il ne mesure donc pas la capacité maximale du broker seul. La sérialisation des requêtes du profil reliability peut ralentir les charges fortes. Le batching/compression introduit un délai volontaire et ne garantit pas un gain lorsque le CPU de validation limite le débit. Deux répétitions donnent un aperçu de la variabilité, pas un intervalle de confiance robuste.'),
      ('Gestion des interruptions', fault_text),
      ('Mécanismes de récupération', '```mermaid\nflowchart LR\n  Send[Publication] --> Queue[File librdkafka]\n  Queue -->|broker disponible| Ack[ACK]\n  Queue -->|indisponible| Retry[Backoff et reconnexion]\n  Retry --> Queue\n  Retry -->|timeout dépassé| Failure[Erreur de livraison visible]\n  Failure --> Replay[Rejeu explicite avec ID stable]\n```\n\n```mermaid\nsequenceDiagram\n  participant P as Producteur\n  participant K as Broker isolé\n  participant C as Consommateur\n  P->>K: Publication avant panne\n  Note over K: arrêt contrôlé\n  P->>P: attente, retry, timeout borné\n  Note over K: redémarrage\n  P->>K: livraison des messages en attente\n  K->>C: rattrapage\n  C->>C: contrôle IDs et lag final\n```'),
      ('Dead Letter Queue', read_text(ROOT / '05_dlq_documentation.md')),
      ('Déduplication et rejeu', 'La clé event_id est stable mais Kafka ne supprime pas automatiquement deux publications métier faites dans deux sessions. EventValidator rejette les IDs déjà vus dans le même état mémoire. La reprise DLQ utilise rejection_id et un sidecar durable d’ACK. Pour une déduplication collective après redémarrage, prévoir un état durable ou une contrainte au stockage, avec le membre responsable.'),
      ('Compatibilité Kafka–Spark', read_text(ROOT / '02_data_contract_validation.md')),
      ('Observabilité', 'Logs JSON avec run_id, compteurs distincts read/validated/enqueued/confirmed/rejected, erreurs, retries locaux et statistiques réseau. Les succès individuels peuvent être masqués par --quiet. Les callbacks de livraison restent actifs. monitor_lag.py lit les offsets de groupes existants; un groupe sans offset affiche null.\n\n```mermaid\nflowchart LR\n  JSON[JSON métier 1.0 inchangé] --> Schema[EVENT_SCHEMA Membre 3]\n  Schema --> Parse[from_json FAILFAST]\n  Parse --> Clean[clean_events inchangé]\n  Clean --> Future[Intégration collective HDFS et ML]\n```'),
      ('Tests automatisés', tests),
      ('Difficultés rencontrées', 'Sandbox Windows nécessitant des commandes autorisées; Docker initialement arrêté; fetch initial sans progression; main encore limité au squelette; GitHub CLI absent; commit d’offset auxiliaire du premier smoke en erreur malgré 100 messages livrés; course de propagation des métadonnées à la création de la DLQ, corrigée par attente bornée; ressources partagées et latences variables. ReportLab/Pillow ont été contraints à des versions compatibles après un premier conflit. pip check signale aussi des dépendances ML héritées hors périmètre (torch/huggingface), non modifiées; la CI utilise une installation propre des seules dépendances ingestion. Ces difficultés ne sont pas masquées par des chiffres inventés.'),
      ('Solutions apportées', 'Réutilisation du dépôt propre, branche créée depuis origin/main, import sélectif Membre 2, broker dédié, capture native Windows, comparaison par watermarks et IDs, mesures archivées et API GitHub authentifiée en mémoire sans journaliser les credentials.'),
      ('Captures d’écran commentées', 'Les PNG screenshots/ proviennent de Graphics.CopyFromScreen. Les captures results_1000, results_10000, results_50000 montrent la lecture des résultats réels dans PowerShell; les autres photographient l’exécution. Certaines premières captures montrent un écran partiellement défilé : elles ne remplacent pas les fichiers JSON complets. Les graphiques figures/ sont des tracés de données, jamais qualifiés de captures.\n\n![Résultats réels à 50 000 événements](screenshots/results_50000.png)\n\n![Tests unitaires finaux](screenshots/102_final_tests.png)'),
      ('Commandes exécutées', 'Voir commands_executed.md et ingestion/README.MD. Les sorties baseline, unitaires, intégration, charge, résilience et Spark sont conservées dans results/. Les gros datasets, journaux temporaires et environnements ne sont pas versionnés.'),
      ('Fichiers créés et modifiés', 'Producteur/validation : instrumentation et routage DLQ rétrocompatibles. Nouveaux modules metrics, benchmark, benchmark_suite, dlq, resilience, monitor_lag et contract_week6. Tests Membre 2 distincts, fixtures de référence Spark, compose dédié, helpers de capture et génération de rapport. Documentation et preuves sous docs/week6/member2. .gitignore renforcé; nouveau workflow CI Membre 2. Aucun code applicatif des autres membres modifié.'),
      ('Contributions GitHub', git_text),
      ('Limites du système', 'Un broker, réplication 1, absence de test de perte définitive du volume Kafka. Pas de TLS/SASL sur ce service de test limité à loopback. DLQ mono-écrivain, reprise au moins une fois, déduplication applicative non persistante. Les champs libres historiques restent ceux du contrat adopté. Le test Spark local ne valide pas tout le déploiement collectif. Les données de performance dépendent de la machine et de sa charge.'),
      ('Travail restant pour la semaine 7', 'Valider le pipeline collectif avec le schéma réellement déployé du Membre 3; confirmer le fuseau des dates DataCo; dimensionner un cluster répliqué, les partitions et la rétention; décider d’un état de déduplication durable et d’une politique de réparation DLQ; refaire les charges sur un environnement dédié; préparer la soutenance avec les commandes fournies.'),
      ('Conclusion', 'Cette livraison réutilise les acquis et fournit des contrôles reproductibles de livraison, qualité, performance et reprise. Les critères effectivement validés sont reliés aux preuves; les limites de déploiement collectif et de garanties de livraison restent clairement distinguées des résultats locaux.')]
    report = '# Livrable Semaine 6 — Membre 2 : Industrialisation, optimisation et résilience de la couche d’ingestion Kafka\n\nAuteur : **Aya Sdour** — Global Supply Chain Disruption Predictor.\n\n'
    report += '\n\n'.join(f'## {i}. {title}\n\n{text}' for i, (title, text) in enumerate(sections, 1)) + '\n'
    (ROOT / '07_final_report.md').write_text(report, encoding='utf-8')
    pdf(report)
    print(json.dumps(dict(runs=len(runs), passed=passed, acknowledged=total, selected_profile=chosen,
                          report=str(ROOT / '07_final_report.md'))))


if __name__ == '__main__':
    main()
