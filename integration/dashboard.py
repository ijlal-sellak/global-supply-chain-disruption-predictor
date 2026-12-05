"""Read-only local dashboard on real PostgreSQL predictions; no synthetic fallback."""
import json
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from integration.common import connection

PAGE="""<!doctype html><html lang="fr"><meta charset="utf-8"><title>Risques logistiques</title>
<style>body{font:16px Arial;background:#eef3f7;color:#183247;max-width:1000px;margin:40px auto;padding:20px}h1{font-size:32px}.cards{display:flex;gap:20px}.card{background:white;padding:25px;border-radius:12px;flex:1}.value{font-size:36px;font-weight:bold}table{width:100%;background:white;border-collapse:collapse;margin-top:25px}td,th{padding:12px;text-align:left;border-bottom:1px solid #ddd}button{padding:10px;background:#174e71;color:white;border:0;border-radius:5px}.error{color:#a12424}</style>
<h1>Risques de retard de livraison</h1><p>Prédictions issues du flux Kafka et du modèle Spark ML. Les taux affichés sont des risques prédits, pas des retards observés.</p>
<button onclick="refresh()">Actualiser</button><p id="status"></p><div class="cards"><div class="card">Prédictions<div id="total" class="value">—</div></div><div class="card">À risque<div id="risk" class="value">—</div></div><div class="card">Taux prédit<div id="rate" class="value">—</div></div></div>
<h2>Pays de destination (30 premiers par volume)</h2><table><thead><tr><th>Pays</th><th>Prédictions</th><th>Risques (%)</th></tr></thead><tbody id="countries"></tbody></table><h2>Modèles utilisés</h2><p id="models"></p>
<script>async function refresh(){try{const r=await fetch('/api/metrics');const d=await r.json();if(!r.ok)throw Error(d.error);document.getElementById('total').textContent=d.total;document.getElementById('risk').textContent=d.risk;document.getElementById('rate').textContent=d.total?(100*d.risk/d.total).toFixed(1)+' %':'Aucune donnée';document.getElementById('models').textContent=d.models.join(', ')||'Aucune prédiction';const body=document.getElementById('countries');body.replaceChildren();for(const row of d.countries){const tr=document.createElement('tr');for(const value of row){const td=document.createElement('td');td.textContent=value;tr.appendChild(td)}body.appendChild(tr)}document.getElementById('status').className='';document.getElementById('status').textContent='Données PostgreSQL — actualisées '+new Date().toLocaleString('fr-FR')}catch(e){document.getElementById('status').textContent='Données indisponibles : '+e.message;document.getElementById('status').className='error'}}refresh();setInterval(refresh,15000)</script></html>"""

def metrics():
    conn=connection()
    try:
        conn.set_session(readonly=True)
        with conn.cursor() as c:
            c.execute('SELECT total_predictions,risk_predictions FROM v_week5_prediction_volume');total,risk=c.fetchone()
            c.execute('SELECT destination_country,total_predictions,risk_percentage FROM v_week5_risk_by_country ORDER BY total_predictions DESC LIMIT 30');countries=c.fetchall()
            c.execute('SELECT DISTINCT model_version FROM prediction_events ORDER BY model_version');models=[r[0] for r in c.fetchall()]
        return dict(total=total,risk=risk,countries=countries,models=models)
    finally:conn.close()

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path=='/':code,body,kind=200,PAGE.encode('utf-8'),'text/html; charset=utf-8'
        elif self.path in ('/api/metrics','/health'):
            try:code,body=200,json.dumps(metrics(),default=str).encode()
            except Exception:code,body=503,b'{"error":"PostgreSQL indisponible ou schema absent"}'
            kind='application/json'
        else:code,body,kind=404,b'Not found','text/plain'
        self.send_response(code);self.send_header('Content-Type',kind);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)

if __name__=='__main__':ThreadingHTTPServer(('0.0.0.0',8501),Handler).serve_forever()
