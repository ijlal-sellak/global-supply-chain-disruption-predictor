"""Read-only local dashboard on real PostgreSQL predictions; no synthetic fallback."""
import json
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from integration.common import connection

PAGE="""<!doctype html><html lang="fr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Global Supply Chain Disruption Predictor</title>
<style>
:root{--bg:#081521;--navy:#0d2236;--sea:#12324d;--card:#0f2234;--bd:#22405c;--tx:#eaf1f7;--mut:#93a9bd;--steel:#8a9bab;--orange:#e8742a;--rust:#b5452b;--yellow:#f2c230;--ok:#2fbf71;--mid:#f2b52b;--hi:#e5484d}
*{box-sizing:border-box}
body{margin:0;font-family:Inter,system-ui,Segoe UI,Arial,sans-serif;color:var(--tx);background-color:var(--bg);background-image:linear-gradient(rgba(143,179,207,.05) 1px,transparent 1px),linear-gradient(90deg,rgba(143,179,207,.05) 1px,transparent 1px),radial-gradient(circle at 15% 0%,#14334f 0%,var(--bg) 60%);background-size:48px 48px,48px 48px,100% 100%;background-attachment:fixed;min-height:100vh}
.wrap{max-width:1200px;margin:auto;padding:18px 20px 40px}
.top{display:flex;align-items:center;gap:12px;flex-wrap:wrap;padding-bottom:14px;border-bottom:3px solid transparent;border-image:repeating-linear-gradient(90deg,var(--yellow) 0 14px,#1a1a1a 14px 28px) 3}
.brand{display:flex;align-items:center;gap:12px}
.brand b{display:block;font-size:15px;letter-spacing:2px;color:var(--yellow)}
.brand small{color:var(--mut);font-size:12px;letter-spacing:1px;text-transform:uppercase}
.live{margin-left:auto;display:flex;align-items:center;gap:10px;color:var(--mut);font-size:14px}
.dot{width:10px;height:10px;border-radius:50%;background:var(--ok);animation:pulse 1.8s infinite}
@keyframes pulse{0%{box-shadow:0 0 0 0 rgba(47,191,113,.7)}70%{box-shadow:0 0 0 12px rgba(47,191,113,0)}100%{box-shadow:0 0 0 0 rgba(47,191,113,0)}}
button{background:var(--orange);color:#1a0d05;border:0;border-radius:6px;padding:10px 16px;font-weight:700;cursor:pointer;letter-spacing:.3px;box-shadow:inset 0 -3px 0 var(--rust)}
button:hover{filter:brightness(1.1)}
.hero{position:relative;margin:18px 0;border-radius:14px;overflow:hidden;border:1px solid var(--bd);background:#0a1a2b}
.hero svg{display:block;width:100%;height:auto}
.htxt{position:absolute;left:28px;top:26px;max-width:30%}
.htxt h1{margin:0;font-size:30px;line-height:1.15;letter-spacing:.2px}
.htxt h1 span{color:var(--orange)}
.htxt p{margin:10px 0 0;color:#c9d7e3;font-size:15px}
.plane{animation:fly 28s linear infinite}
@keyframes fly{from{transform:translateX(-160px)}to{transform:translateX(1400px)}}
.ship{animation:drift 10s ease-in-out infinite}
@keyframes drift{0%,100%{transform:translate(0,0)}50%{transform:translate(16px,2px)}}
.lift{animation:lift 7s ease-in-out infinite}
@keyframes lift{0%,15%{transform:translateY(0)}50%,65%{transform:translateY(42px)}100%{transform:translateY(0)}}
.wave{fill:none;stroke:rgba(143,179,207,.35);stroke-width:1.5;stroke-dasharray:18 14;animation:wave 5s linear infinite}
@keyframes wave{to{stroke-dashoffset:-128}}
.route{padding:18px 22px}
.route h2{margin:0}
.stops{display:flex;list-style:none;padding:0;margin:18px 0 4px;position:relative}
.stops::before{content:'';position:absolute;top:8px;left:8%;right:8%;border-top:2px dashed rgba(232,116,42,.6)}
.runner{position:absolute;top:3px;left:8%;width:16px;height:11px;background:var(--orange);border:1px solid var(--rust);border-radius:2px;animation:run 9s linear infinite}
@keyframes run{from{left:8%}to{left:91%}}
.stops li{flex:1;text-align:center;position:relative;font-size:13px}
.stops li::before{content:'';display:block;width:18px;height:18px;margin:0 auto 8px;border-radius:50%;background:var(--bg);border:3px solid var(--yellow);position:relative;z-index:1}
.stops li:last-child::before{background:var(--orange);border-color:var(--orange)}
.stops b{display:block}
.stops span{color:var(--mut);font-size:12px}
.note{color:var(--mut);font-size:13px;margin:14px 0 18px;padding-left:12px;border-left:3px solid var(--yellow)}
.error{display:none;background:rgba(229,72,77,.15);border:1px solid var(--hi);color:#fecaca;padding:12px 16px;border-radius:10px;margin-bottom:18px}
.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:18px}
.card{background:var(--card);border:1px solid var(--bd);border-radius:12px;padding:20px;box-shadow:0 10px 30px rgba(0,0,0,.25)}
.box{position:relative;overflow:hidden;border-radius:6px;border-left:8px solid var(--c,var(--orange));padding:16px 18px 18px;background-image:repeating-linear-gradient(90deg,rgba(255,255,255,.035) 0 4px,transparent 4px 12px)}
.box::after{content:'';position:absolute;right:8px;top:8px;width:10px;height:10px;border:2px solid var(--c,var(--orange));border-radius:2px;opacity:.7}
.tag{display:inline-block;font-family:ui-monospace,Consolas,monospace;font-size:11px;letter-spacing:1.5px;color:#0b1622;background:var(--c,var(--orange));padding:2px 8px;border-radius:3px}
.lbl{color:var(--mut);font-size:13px;text-transform:uppercase;letter-spacing:1px;margin-top:10px}
.val{font-size:36px;font-weight:800;margin-top:4px;font-variant-numeric:tabular-nums}
.red{color:var(--hi)}
.gauge{display:flex;align-items:center;gap:14px}
.badges{display:flex;flex-wrap:wrap;gap:6px;margin-top:8px}
.badge{font-family:ui-monospace,Consolas,monospace;font-size:11px;padding:3px 8px;border-radius:3px;color:var(--yellow);border:1px dashed rgba(242,194,48,.6)}
.two{display:grid;grid-template-columns:2fr 1fr;gap:18px;margin-top:18px}
h2{font-size:16px;margin:0 0 14px;letter-spacing:.3px}
h2::before{content:'';display:inline-block;width:10px;height:10px;background:var(--orange);margin-right:8px;border-radius:2px}
.bar{display:grid;grid-template-columns:130px 1fr 52px;gap:10px;align-items:center;margin:7px 0;font-size:14px}
.track{height:12px;background:rgba(255,255,255,.06);border-radius:3px;overflow:hidden}
.fill{height:100%;border-radius:3px;transition:width .8s;background-image:repeating-linear-gradient(90deg,rgba(0,0,0,.18) 0 2px,transparent 2px 7px)}
.name{white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.donut{display:flex;flex-direction:column;align-items:center;gap:12px}
.legend{display:flex;gap:16px;font-size:13px;color:var(--mut)}
.legend i{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:6px}
.tools{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;margin-bottom:12px}
input{background:rgba(255,255,255,.05);border:1px solid var(--bd);color:var(--tx);padding:9px 12px;border-radius:6px;min-width:220px}
input:focus{outline:2px solid var(--yellow);outline-offset:1px}
table{width:100%;border-collapse:collapse;font-size:14px}
th{position:sticky;top:0;background:#132b42;text-align:left;color:var(--mut);font-weight:600;padding:10px;border-bottom:2px solid var(--orange);cursor:pointer;user-select:none;text-transform:uppercase;font-size:12px;letter-spacing:1px}
td{padding:10px;border-bottom:1px solid rgba(255,255,255,.05)}
tr:hover td{background:rgba(232,116,42,.06)}
.lvl{font-size:12px;padding:3px 9px;border-radius:3px;font-weight:700}
.scroll{max-height:460px;overflow:auto}
.empty{color:var(--mut);text-align:center;padding:30px}
footer{margin-top:28px;text-align:center;color:var(--mut);font-size:13px}
@media (prefers-reduced-motion:reduce){.plane,.ship,.lift,.wave,.runner,.dot{animation:none}}
@media(max-width:900px){.grid{grid-template-columns:1fr 1fr}.two{grid-template-columns:1fr}.htxt{position:static;max-width:none;padding:18px 18px 0}.htxt h1{font-size:24px}}
@media(max-width:560px){.grid{grid-template-columns:1fr}.bar{grid-template-columns:90px 1fr 46px}.stops{flex-wrap:wrap;row-gap:14px}.stops li{flex:0 0 33%}.stops::before,.runner{display:none}}
</style></head><body>
<div class="wrap">
<header class="top">
<div class="brand">
<svg width="46" height="46" viewBox="0 0 48 48" aria-hidden="true"><circle cx="24" cy="22" r="17" fill="#12324d" stroke="#8fb3cf" stroke-width="1.6"/><ellipse cx="24" cy="22" rx="7" ry="17" fill="none" stroke="#8fb3cf" stroke-width="1.1"/><path d="M7 22h34M10 13h28M10 31h28" stroke="#8fb3cf" stroke-width="1"/><path d="M5 14 Q24 -5 41 11" fill="none" stroke="#f2c230" stroke-width="2.6" stroke-linecap="round"/><path d="M44 14 L35 12 L41 5 Z" fill="#f2c230"/><rect x="10" y="28" width="28" height="15" rx="1.5" fill="#e8742a"/><path d="M14.5 30.5v10M19 30.5v10M23.5 30.5v10M28 30.5v10M32.5 30.5v10" stroke="#b5452b" stroke-width="1.5"/><rect x="10" y="28" width="28" height="15" rx="1.5" fill="none" stroke="#7a2e18" stroke-width="1.2"/></svg>
<div><b>GSCDP</b><small>Supply Chain · Analyse prédictive</small></div>
</div>
<div class="live"><span class="dot"></span><span id="status">Connexion...</span><button onclick="refresh()">Actualiser</button></div>
</header>

<section class="hero">
<div class="htxt"><h1>Global Supply Chain <span>Disruption</span> Predictor</h1><p>Risques de retard de livraison en temps réel, du port d'origine au client final.</p></div>
<svg viewBox="0 0 1200 300" role="img" aria-label="Port de commerce : porte-conteneurs, grue portique et piles de conteneurs">
<defs>
<linearGradient id="sky" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#0a1a2b"/><stop offset=".55" stop-color="#173653"/><stop offset="1" stop-color="#7a4a3a"/></linearGradient>
<linearGradient id="seaG" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#16405f"/><stop offset="1" stop-color="#06121e"/></linearGradient>
<radialGradient id="sun" cx=".5" cy=".5" r=".5"><stop offset="0" stop-color="#ffb066" stop-opacity=".85"/><stop offset="1" stop-color="#ffb066" stop-opacity="0"/></radialGradient>
<pattern id="rib" width="5" height="10" patternUnits="userSpaceOnUse"><rect width="2" height="10" fill="rgba(0,0,0,.22)"/></pattern>
<clipPath id="below"><rect x="0" y="64" width="1200" height="240"/></clipPath>
</defs>
<rect width="1200" height="300" fill="url(#sky)"/>
<circle cx="560" cy="208" r="120" fill="url(#sun)"/>
<circle cx="560" cy="208" r="26" fill="#ffc27a" opacity=".8"/>
<g fill="#cfdbe6" opacity=".6"><circle cx="120" cy="30" r="1.2"/><circle cx="420" cy="22" r="1"/><circle cx="760" cy="34" r="1.2"/><circle cx="1010" cy="18" r="1"/><circle cx="300" cy="60" r=".9"/></g>
<g class="plane"><g transform="translate(0 42)" fill="#dbe5ee"><path d="M0 6 L38 4 Q46 5 38 8 L0 8 Z"/><path d="M14 6 L24 -6 L29 -6 L24 6 Z"/><path d="M16 8 L26 18 L31 18 L25 8 Z"/><path d="M0 6 L-4 -2 L2 -2 L6 6 Z"/></g><path d="M-6 49 L-90 49" stroke="rgba(219,229,238,.25)" stroke-width="2"/></g>
<rect y="205" width="1200" height="95" fill="url(#seaG)"/>
<g class="ship">
<path d="M396 188 L790 188 L768 230 L420 230 Z" fill="#1b2733"/>
<path d="M410 218 L776 218 L768 230 L420 230 Z" fill="#b5452b"/>
<rect x="400" y="186" width="390" height="4" fill="#2e3f50"/>
<rect x="404" y="140" width="40" height="48" fill="#d9e2ea"/>
<rect x="410" y="128" width="28" height="12" fill="#c3ced8"/>
<g fill="#244a6b"><rect x="409" y="147" width="30" height="5"/><rect x="409" y="158" width="30" height="5"/><rect x="413" y="131" width="20" height="4"/></g>
<rect x="424" y="112" width="8" height="16" fill="#e8742a"/>
<rect x="452" y="176" width="34" height="16" fill="#e8742a"/><rect x="452" y="176" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="452" y="160" width="34" height="16" fill="#e8742a"/><rect x="452" y="160" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="452" y="144" width="34" height="16" fill="#f2c230"/><rect x="452" y="144" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="486" y="176" width="34" height="16" fill="#e8742a"/><rect x="486" y="176" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="486" y="160" width="34" height="16" fill="#2f6f8f"/><rect x="486" y="160" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="486" y="144" width="34" height="16" fill="#3f8f6b"/><rect x="486" y="144" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="520" y="176" width="34" height="16" fill="#e8742a"/><rect x="520" y="176" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="520" y="160" width="34" height="16" fill="#2f6f8f"/><rect x="520" y="160" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="554" y="176" width="34" height="16" fill="#b5452b"/><rect x="554" y="176" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="554" y="160" width="34" height="16" fill="#3f8f6b"/><rect x="554" y="160" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="554" y="144" width="34" height="16" fill="#2f6f8f"/><rect x="554" y="144" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="588" y="176" width="34" height="16" fill="#b5452b"/><rect x="588" y="176" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="588" y="160" width="34" height="16" fill="#f2c230"/><rect x="588" y="160" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="588" y="144" width="34" height="16" fill="#8a9bab"/><rect x="588" y="144" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="622" y="176" width="34" height="16" fill="#b5452b"/><rect x="622" y="176" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="622" y="160" width="34" height="16" fill="#b5452b"/><rect x="622" y="160" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="656" y="176" width="34" height="16" fill="#e8742a"/><rect x="656" y="176" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="656" y="160" width="34" height="16" fill="#f2c230"/><rect x="656" y="160" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="656" y="144" width="34" height="16" fill="#2f6f8f"/><rect x="656" y="144" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="690" y="176" width="34" height="16" fill="#e8742a"/><rect x="690" y="176" width="34" height="16" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/>
</g>
<path class="wave" d="M0 238 Q30 232 60 238 T120 238 T180 238 T240 238 T300 238 T360 238 T420 238 T480 238 T540 238 T600 238 T660 238 T720 238 T780 238 T840 238"/>
<path class="wave" d="M0 262 Q30 256 60 262 T120 262 T180 262 T240 262 T300 262 T360 262 T420 262 T480 262 T540 262 T600 262 T660 262 T720 262 T780 262 T840 262" style="animation-duration:7s"/>
<rect x="812" y="205" width="388" height="95" fill="#2a3440"/>
<rect x="812" y="205" width="388" height="5" fill="#f2c230"/>
<g fill="#1a222b"><rect x="830" y="198" width="8" height="7" rx="2"/><rect x="890" y="198" width="8" height="7" rx="2"/></g>
<rect x="930" y="183" width="46" height="22" fill="#8a9bab"/><rect x="930" y="183" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="930" y="161" width="46" height="22" fill="#2f6f8f"/><rect x="930" y="161" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="930" y="139" width="46" height="22" fill="#e8742a"/><rect x="930" y="139" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="930" y="117" width="46" height="22" fill="#e8742a"/><rect x="930" y="117" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="978" y="183" width="46" height="22" fill="#b5452b"/><rect x="978" y="183" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="978" y="161" width="46" height="22" fill="#b5452b"/><rect x="978" y="161" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="978" y="139" width="46" height="22" fill="#8a9bab"/><rect x="978" y="139" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="1026" y="183" width="46" height="22" fill="#e8742a"/><rect x="1026" y="183" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="1026" y="161" width="46" height="22" fill="#f2c230"/><rect x="1026" y="161" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="1026" y="139" width="46" height="22" fill="#e8742a"/><rect x="1026" y="139" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="1026" y="117" width="46" height="22" fill="#b5452b"/><rect x="1026" y="117" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="1026" y="95" width="46" height="22" fill="#e8742a"/><rect x="1026" y="95" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="1074" y="183" width="46" height="22" fill="#e8742a"/><rect x="1074" y="183" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="1074" y="161" width="46" height="22" fill="#b5452b"/><rect x="1074" y="161" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="1122" y="183" width="46" height="22" fill="#f2c230"/><rect x="1122" y="183" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="1122" y="161" width="46" height="22" fill="#b5452b"/><rect x="1122" y="161" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="1122" y="139" width="46" height="22" fill="#e8742a"/><rect x="1122" y="139" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="1122" y="117" width="46" height="22" fill="#e8742a"/><rect x="1122" y="117" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="1170" y="183" width="46" height="22" fill="#b5452b"/><rect x="1170" y="183" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="1170" y="161" width="46" height="22" fill="#f2c230"/><rect x="1170" y="161" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/><rect x="1170" y="139" width="46" height="22" fill="#e8742a"/><rect x="1170" y="139" width="46" height="22" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/>
<g clip-path="url(#below)"><g class="lift"><path d="M697 -40 V84 M719 -40 V84" stroke="#9aa9b6" stroke-width="1.2"/><rect x="684" y="84" width="48" height="6" fill="#3b4652"/><rect x="686" y="90" width="44" height="20" fill="#f2c230"/><rect x="686" y="90" width="44" height="20" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/></g></g>
<g fill="#f2c230" stroke="#9b7a10" stroke-width="1">
<rect x="846" y="54" width="10" height="151"/><rect x="900" y="54" width="10" height="151"/>
<path d="M856 120 L900 90 M856 90 L900 120 M856 170 L900 140 M856 140 L900 170" fill="none" stroke="#c99d18" stroke-width="3"/>
<rect x="640" y="50" width="330" height="12"/>
<rect x="872" y="30" width="56" height="20"/>
<path d="M851 50 L878 14 L905 50" fill="none" stroke="#c99d18" stroke-width="3"/>
<rect x="690" y="62" width="36" height="8" fill="#3b4652" stroke="none"/>
</g>
<g fill="#d9e2ea"><rect x="878" y="35" width="10" height="7"/><rect x="893" y="35" width="10" height="7"/><rect x="908" y="35" width="10" height="7"/></g>
<g>
<rect x="940" y="232" width="96" height="26" fill="#2f6f8f"/><rect x="940" y="232" width="96" height="26" fill="url(#rib)" stroke="#0a1622" stroke-width=".8"/>
<rect x="936" y="258" width="104" height="5" fill="#141b22"/>
<path d="M1042 240 H1066 L1078 252 V263 H1042 Z" fill="#e8742a"/>
<rect x="1050" y="243" width="13" height="8" fill="#244a6b"/>
<g fill="#0c1117"><circle cx="956" cy="266" r="6"/><circle cx="972" cy="266" r="6"/><circle cx="1020" cy="266" r="6"/><circle cx="1066" cy="266" r="6"/></g>
</g>
</svg>
</section>

<section class="card route">
<h2>Itinéraire des données</h2>
<ol class="stops"><i class="runner"></i>
<li><b>Kafka</b><span>Port d'entrée</span></li>
<li><b>Spark Streaming</b><span>Transit</span></li>
<li><b>HDFS Parquet</b><span>Entrepôt</span></li>
<li><b>Spark MLlib</b><span>Contrôle des risques</span></li>
<li><b>PostgreSQL</b><span>Stockage</span></li>
<li><b>Dashboard</b><span>Livraison</span></li>
</ol>
</section>
<p class="note">Prédictions issues du flux Kafka et du modèle Spark ML. Les taux affichés sont des risques prédits, pas des retards observés.</p>
<div id="err" class="error"></div>
<div class="grid">
<div class="card box" style="--c:#8fb3cf"><span class="tag">CTR-01</span><div class="lbl">Prédictions</div><div id="total" class="val">—</div></div>
<div class="card box" style="--c:#e5484d"><span class="tag">CTR-02</span><div class="lbl">Commandes à risque</div><div id="risk" class="val red">—</div></div>
<div class="card box" style="--c:#e8742a"><span class="tag">CTR-03</span><div class="lbl">Taux de risque prédit</div><div class="gauge"><svg width="70" height="70" viewBox="0 0 36 36"><circle cx="18" cy="18" r="15.9" fill="none" stroke="rgba(255,255,255,.08)" stroke-width="3.5"/><circle id="ring" cx="18" cy="18" r="15.9" fill="none" stroke="#2fbf71" stroke-width="3.5" stroke-dasharray="0 100" transform="rotate(-90 18 18)" style="transition:stroke-dasharray .8s"/></svg><div id="rate" class="val">—</div></div></div>
<div class="card box" style="--c:#f2c230"><span class="tag">CTR-04</span><div class="lbl">Modèles utilisés</div><div id="mcount" class="val">—</div><div id="models" class="badges"></div></div>
</div>
<div class="two">
<div class="card"><h2>Top 15 pays de destination par risque prédit</h2><div id="bars"></div></div>
<div class="card donut"><h2>Répartition des prédictions</h2><svg width="180" height="180" viewBox="0 0 42 42"><circle cx="21" cy="21" r="15.9" fill="none" stroke="#2fbf71" stroke-width="6"/><circle id="dRisk" cx="21" cy="21" r="15.9" fill="none" stroke="#e5484d" stroke-width="6" stroke-dasharray="0 100" transform="rotate(-90 21 21)" style="transition:stroke-dasharray .8s"/><text id="dTxt" x="21" y="23" text-anchor="middle" fill="#eaf1f7" font-size="6" font-weight="700">—</text></svg><div class="legend"><span><i style="background:#e5484d"></i>À risque</span><span><i style="background:#2fbf71"></i>Sans risque</span></div></div>
</div>
<div class="card" style="margin-top:18px"><div class="tools"><h2 style="margin:0">Manifeste par pays de destination (30 premiers par volume)</h2><input id="q" placeholder="Rechercher un pays..." oninput="draw()"></div>
<div class="scroll"><table><thead><tr><th onclick="sortBy(0)">Pays ↕</th><th onclick="sortBy(1)">Prédictions ↕</th><th onclick="sortBy(2)">Risque (%) ↕</th><th>Niveau</th></tr></thead><tbody id="countries"></tbody></table></div></div>
<footer>Données PostgreSQL · Spark MLlib (Logistic Regression, Random Forest, GBT) · Docker</footer>
</div>
<script>
let rows=[],sortCol=1,sortAsc=false;
const $=id=>document.getElementById(id);
const color=p=>p<30?'#2fbf71':p<60?'#f2b52b':'#e5484d';
const level=p=>p<30?'Faible':p<60?'Moyen':'Élevé';
function count(el,to,suffix){const from=parseFloat(el.dataset.v||0);el.dataset.v=to;const t0=performance.now();const step=t=>{const k=Math.min((t-t0)/700,1);const v=from+(to-from)*k;el.textContent=suffix?v.toFixed(1)+suffix:Math.round(v).toLocaleString('fr-FR');if(k<1)requestAnimationFrame(step)};requestAnimationFrame(step)}
function sortBy(c){sortAsc=sortCol===c?!sortAsc:c===0;sortCol=c;draw()}
function draw(){const q=$('q').value.toLowerCase();const body=$('countries');body.replaceChildren();
const list=rows.filter(r=>String(r[0]).toLowerCase().includes(q)).sort((a,b)=>{const x=a[sortCol],y=b[sortCol];const r=typeof x==='string'?x.localeCompare(y):x-y;return sortAsc?r:-r});
if(!list.length){const tr=document.createElement('tr');const td=document.createElement('td');td.colSpan=4;td.className='empty';td.textContent='Aucun pays';tr.appendChild(td);body.appendChild(tr);return}
for(const r of list){const p=r[2];const tr=document.createElement('tr');
const a=document.createElement('td');a.textContent=r[0];
const b=document.createElement('td');b.textContent=r[1].toLocaleString('fr-FR');
const c=document.createElement('td');const w=document.createElement('div');w.className='bar';w.style.gridTemplateColumns='1fr 52px';w.style.margin='0';const tk=document.createElement('div');tk.className='track';const f=document.createElement('div');f.className='fill';f.style.width=Math.min(p,100)+'%';f.style.backgroundColor=color(p);tk.appendChild(f);const s=document.createElement('span');s.textContent=p.toFixed(1)+' %';w.append(tk,s);c.appendChild(w);
const d=document.createElement('td');const l=document.createElement('span');l.className='lvl';l.textContent=level(p);l.style.color=color(p);l.style.background=color(p)+'22';d.appendChild(l);
tr.append(a,b,c,d);body.appendChild(tr)}}
function bars(){const box=$('bars');box.replaceChildren();const top=[...rows].sort((a,b)=>b[2]-a[2]).slice(0,15);
if(!top.length){const e=document.createElement('div');e.className='empty';e.textContent="Aucune prédiction pour l'instant, en attente du flux Kafka";box.appendChild(e);return}
for(const r of top){const p=r[2];const row=document.createElement('div');row.className='bar';const n=document.createElement('span');n.className='name';n.textContent=r[0];const tk=document.createElement('div');tk.className='track';const f=document.createElement('div');f.className='fill';f.style.width='0';f.style.backgroundColor=color(p);tk.appendChild(f);const v=document.createElement('span');v.textContent=p.toFixed(1)+'%';row.append(n,tk,v);box.appendChild(row);requestAnimationFrame(()=>requestAnimationFrame(()=>f.style.width=Math.min(p,100)+'%'))}}
async function refresh(){try{const r=await fetch('/api/metrics');const d=await r.json();if(!r.ok)throw Error(d.error);
const total=Number(d.total)||0,risk=Number(d.risk)||0,rate=total?100*risk/total:0;
count($('total'),total);count($('risk'),risk);
if(total){count($('rate'),rate,' %')}else{$('rate').textContent='—'}
$('ring').setAttribute('stroke-dasharray',rate.toFixed(1)+' 100');$('ring').setAttribute('stroke',color(rate));
$('dRisk').setAttribute('stroke-dasharray',rate.toFixed(1)+' 100');$('dTxt').textContent=total?rate.toFixed(1)+'%':'—';
$('mcount').textContent=d.models.length;const m=$('models');m.replaceChildren();
if(!d.models.length){m.textContent='Aucune prédiction'}for(const x of d.models){const s=document.createElement('span');s.className='badge';s.textContent=x;m.appendChild(s)}
rows=d.countries.map(r=>[String(r[0]),Number(r[1])||0,Number(r[2])||0]);bars();draw();
$('err').style.display='none';$('status').textContent='LIVE · '+new Date().toLocaleTimeString('fr-FR')}
catch(e){$('err').style.display='block';$('err').textContent='Données indisponibles : '+e.message;$('status').textContent='Hors ligne'}}
refresh();setInterval(refresh,15000);
</script></body></html>
"""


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
