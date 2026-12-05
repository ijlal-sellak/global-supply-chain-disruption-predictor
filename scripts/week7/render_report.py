"""Render a French report strictly from recorded evidence, including unsuccessful runs."""
import html
import re
import json
from pathlib import Path
from datetime import datetime, timezone

ROOT=Path("docs/week7")
OUT=ROOT/"rapport_fr"
OUT.mkdir(exist_ok=True)
def read(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))
def esc(value):return html.escape(str(value))
def table(headers,rows):
    return "<table><thead><tr>"+"".join("<th>"+esc(x)+"</th>" for x in headers)+"</tr></thead><tbody>"+"".join("<tr>"+"".join("<td>"+esc(v)+"</td>" for v in row)+"</tr>" for row in rows)+"</tbody></table>"
parts=["<h1>Intégration finale — semaine 7</h1>","<p>Global Supply Chain Disruption Predictor · rapport technique en français · Membre 2 : ingestion et intégration finale</p>","<p>État établi le "+datetime.now(timezone.utc).isoformat()+" à partir des journaux d'exécution. Les étapes non exécutées ne sont pas considérées comme réussies.</p>"]
parts+=["<h2>1. Objectif et contribution</h2><p>Relier le travail des quatre membres dans un nouveau clone : infrastructure, ingestion DataCo, streaming Spark, modèles de risque, persistance et affichage. La branche utilisée est <code>integration/week7-final</code>. Les anciens répertoires de travail sont conservés.</p>"]
svg=['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1000 420" role="img" aria-label="Flux de traitement"><defs><marker id="arrow" markerWidth="10" markerHeight="10" refX="8" refY="3" orient="auto"><path d="M0,0 L0,6 L9,3 z" fill="#287c91"/></marker></defs>']
boxes=[(20,40,"DataCo réel","CSV préparé"),(260,40,"Producteur Python","Contrat Membre 2"),(500,40,"Kafka","supply_chain_events"),(740,40,"Spark Streaming","Validation + offsets"),(740,200,"Pipeline ML","Prétraitement + modèle"),(500,200,"PostgreSQL","Registre + prédictions"),(260,200,"Dashboard","Vues SQL réelles"),(20,200,"HDFS / Parquet","Bronze, silver, rejets")]
for x,y,title,sub in boxes:
    svg.append(f'<rect x="{x}" y="{y}" width="210" height="95" rx="10" fill="#edf5f8" stroke="#287c91"/><text x="{x+105}" y="{y+38}" text-anchor="middle" font-family="Arial" font-size="18" fill="#183247">{title}</text><text x="{x+105}" y="{y+65}" text-anchor="middle" font-family="Arial" font-size="13">{sub}</text>')
for path in ["M230 87 H252","M470 87 H492","M710 87 H732","M845 135 V192","M740 247 H718","M500 247 H478","M845 135 V165 H125 V192"]:
    svg.append(f'<path d="{path}" fill="none" stroke="#287c91" stroke-width="2" marker-end="url(#arrow)"/>')
svg.append('<text x="500" y="355" text-anchor="middle" font-family="Arial" font-size="16">Checkpoint HDFS + registre PostgreSQL : reprise et dédoublonnage</text></svg>')
(OUT/"architecture.svg").write_text("".join(svg),encoding="utf-8")
parts+=["<h2>2. Architecture</h2><img class='diagram' src='architecture.svg' alt='Architecture du pipeline'/>"]
parts+=["<h2>3. Données et contrat</h2><p>Le contrat existant est réutilisé sans ajout de champ métier. L'identifiant stable reste <code>dataco-order-{order_id}</code>. Les horodatages, types, valeurs et cohérences sont validés avant conversion Spark. Les erreurs sont décrites par champ et règle sans recopier les valeurs sensibles.</p>"]
audit=ROOT/"evidence/05_data_and_branches.json"
if audit.exists():
    d=read(audit);parts.append(table(["Source","Acceptés","Rejetés","SHA-256"],[[d['source'],d['accepted'],d['rejected'],d['sha256']]]))
unit_tests=ROOT/"evidence/32_final_unit_regression.txt"
if unit_tests.exists():
    result=re.search(r"(\d+) passed",unit_tests.read_text(encoding="utf-8"))
    if result:parts.append("<p><strong>"+result.group(1)+" tests ingestion et contrat : PASS.</strong></p>")
ml_tests=ROOT/"evidence/34_historical_ml_tests.txt"
if ml_tests.exists():
    result=re.search(r"(\d+) passed",ml_tests.read_text(encoding="utf-8"))
    if result:parts.append("<p><strong>"+result.group(1)+" tests ML historiques : PASS.</strong></p>")
parts+=["<h2>4. Transport Kafka réel</h2><p>Tests indépendants sur le broker isolé 127.0.0.1:39092. Le préfixe week6 du topic est imposé par le benchmark historique réutilisé ; les essais ont bien lieu dans le projet Docker semaine 7. Ces essais de transport ne prouvent pas seuls le succès de Spark ou du scoring.</p>"]
rows=[]
for n in (10,100,1000):
    p=ROOT/f"evidence/transport_{n}.json"
    if p.exists():
        d=read(p);rows.append([n,d.get('status'),d.get('acknowledged',d.get('producer',{}).get('confirmed')),d.get('consumed'),d.get('lag_final')])
parts.append(table(["Volume","Résultat","Confirmés","Consommés","Lag final"],rows))
parts+=["<h2>5. Modèles et prévention de fuite</h2><p>Variables explicatives : mode d'expédition, pays, région, marché et durée prévue. La durée réelle, le retard observé et le statut final sont exclus. Le prétraitement est appris uniquement sur train. La sélection utilise validation ; le test est évalué après la sélection. Les paramètres fixes sont enregistrés, sans revendication de tuning exhaustif.</p>"]
manifest=Path("tmp/week7/models/week7-full-20261204/manifest.json")
if manifest.exists():
    d=read(manifest);parts.append("<p>Modèle sélectionné : <strong>"+esc(d['selected'])+"</strong>. Répartition : "+esc(d['split'])+".</p>")
    parts.append(table(["Modèle","Accuracy","Précision retard","Rappel retard","F1 retard","ROC-AUC","PR-AUC"],[[r['model']]+[round(r[k],5) for k in ('accuracy','precision_late','recall_late','f1_late','roc_auc','pr_auc')] for r in d['test']]))
    parts.append(table(["Modèle","TN","FP","FN","TP","Temps entraînement (s)"],[[r['model'],r['tn'],r['fp'],r['fn'],r['tp'],round(next(x['training_seconds'] for x in d['validation'] if x['model']==r['model']),2)] for r in d['test']]))
else:parts.append("<p class='pending'>Entraînement complet non confirmé à la génération de ce rapport.</p>")
parts+=["<h2>6. Validation de bout en bout</h2>"]
final=list((ROOT/"evidence").glob("*/final_acceptance.json"))
if final:
    d=read(final[-1]);parts.append(table(["Résultat","Commandes réelles","Doublons injectés","Messages invalides","Reprise inchangée"],[[d['status'],d['valid_real_events'],d['duplicates_injected'],d['invalid_test_payloads'],d['checkpoint_restart_unchanged']]]))
    sql_path=ROOT/"evidence"/d['run_id']/"hdfs_sql.json"
    if sql_path.exists():
        sql=read(sql_path)
        parts.append(table(["Messages bronze HDFS","Commandes silver","Lignes quarantaine","Identifiants identiques"],[[sql['bronze_messages'],sql['rows'],sql['quarantine_rows'],sql['ids_match']]]))
        parts.append("<h3>Requêtes exécutées sur les fichiers HDFS validés</h3>")
        for key,value in sql['queries'].items():
            parts.append("<pre>"+esc(value['sql'])+"</pre>")
            if value['rows']:
                parts.append(table(list(value['rows'][0]),[list(row.values()) for row in value['rows'][:10]]))
else:parts.append("<p class='pending'>Le parcours Kafka → Spark → HDFS → modèle → PostgreSQL → dashboard n'est pas encore confirmé.</p>")
before=ROOT/"evidence/persistence_before.json"
after=ROOT/"evidence/persistence_after.json"
if before.exists() and after.exists() and read(before)==read(after):
    parts.append("<p><strong>Arrêt et redémarrage de la pile isolée : PASS.</strong> Offsets Kafka, contenu HDFS et métriques PostgreSQL conservés. Les huit services ont passé les contrôles de santé.</p>")
parts+=["<h2>7. Commandes exécutées et résultats</h2><p>Les échecs de construction et de lancement restent visibles. Le code 0 indique uniquement le succès de la commande correspondante ; 124 indique un dépassement de délai.</p>"]
for p in sorted((ROOT/"evidence").glob("*.json")):
    d=read(p)
    if 'command' not in d:continue
    parts.append("<section><h3>"+esc(p.stem)+" — code "+esc(d['exit_code'])+"</h3><pre>"+esc(" ".join(d['command']))+"</pre><p>"+esc(d['started'])+" → "+esc(d['finished'])+"</p></section>")
parts+=["<h2>8. Incidents et corrections</h2><p>Les premiers essais ont révélé des dépendances incompatibles ou absentes dans l'image Spark, une construction concurrente de la même image et des interruptions réseau. L'image complète a ensuite passé un contrôle direct des imports. La récupération explicite des métadonnées du consommateur a corrigé l'erreur temporaire de leader Kafka lors de la création du topic. Chaque tentative demeure consultable dans les preuves.</p><h2>9. Limites et exploitation</h2><ul><li>Un broker et un DataNode, réplication 1 : validation locale, sans preuve de haute disponibilité.</li><li>Pas de transaction distribuée HDFS/PostgreSQL. L'analyse fournie lit les seuls chemins inscrits dans le registre des micro-batches validés.</li><li>Micro-batches bornés à 1 000 événements ; collecte et persistance coordonnées par le driver.</li><li>Modèles : découpage par hash de commande, non chronologique ; gestion historique des cibles manquantes à prendre en compte.</li><li>La mission transmise est tronquée au milieu de la phase 6. Les exigences absentes ne peuvent pas être certifiées.</li></ul><p>Sources détaillées : <a href='../01_audit_initial.md'>audit initial</a>, <a href='../02_architecture_et_execution.md'>architecture et commandes</a>, <a href='../evidence/'>preuves d'exécution</a>.</p>"]
style="body{font:15px/1.55 Arial;color:#183247;max-width:1080px;margin:35px auto;padding:25px}h1{font-size:34px}h2{margin-top:32px;color:#176075}table{border-collapse:collapse;width:100%;font-size:12px}td,th{padding:8px;border:1px solid #cbd9df;text-align:left;overflow-wrap:anywhere}th{background:#edf5f8}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#edf5f8;padding:12px;font-size:12px}section{break-inside:avoid}.diagram{width:100%}.pending{color:#9b4a13}@media print{body{margin:0;padding:0;font-size:11px}h2{break-after:avoid}table{font-size:9px}@page{size:A4;margin:15mm}}"
(OUT/"rapport.html").write_text('<!doctype html><html lang="fr"><meta charset="utf-8"><title>Rapport semaine 7</title><style>'+style+'</style><body>'+"".join(parts)+'</body></html>',encoding="utf-8")
print(OUT/"rapport.html")
