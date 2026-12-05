"""Capture actual local service pages and print the evidence report; no fabricated screenshots."""
import json
import subprocess
import time
from datetime import datetime,timezone
from pathlib import Path

browser=Path("C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe")
if not browser.exists():raise FileNotFoundError("Microsoft Edge not found")
stamp=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
out=Path("docs/week7/rapport_fr/captures")/stamp
out.mkdir(parents=True)
report=Path("docs/week7/rapport_fr/rapport.html").resolve()
entries=[("dashboard","http://127.0.0.1:18501"),("spark","http://127.0.0.1:18080"),("hdfs","http://127.0.0.1:19870"),("rapport",report.as_uri())]
def wait_for_artifact(path, signature, timeout=60):
    """Edge on Windows may return before its child writes the output."""
    deadline=time.monotonic()+timeout
    previous=-1
    while time.monotonic()<deadline:
        if path.exists():
            data=path.read_bytes()
            complete=(data.endswith(b"%%EOF\n") or data.rstrip().endswith(b"%%EOF")) if signature==b"%PDF" else data.endswith(b"IEND\xaeB`\x82")
            if data.startswith(signature) and complete and len(data)==previous:
                return True
            previous=len(data)
        time.sleep(0.5)
    return False

results=[]
for name,url in entries:
    profile=Path("tmp/week7/browser")/(stamp+"-"+name)
    command=[str(browser),"--headless=new","--disable-gpu","--disable-background-networking","--no-first-run","--no-default-browser-check","--hide-scrollbars","--window-size=1440,1050","--virtual-time-budget=10000","--user-data-dir="+str(profile.resolve()),"--screenshot="+str((out/(name+".png")).resolve()),url]
    with (out/(name+".txt")).open("w",encoding="utf-8") as log:
        try:
            result=subprocess.run(command,stdout=log,stderr=subprocess.STDOUT,timeout=120,creationflags=subprocess.CREATE_NO_WINDOW)
            code=result.returncode
        except subprocess.TimeoutExpired:code=124
    results.append(dict(page=name,url=url,exit_code=code,image_exists=wait_for_artifact(out/(name+".png"),b"\x89PNG\r\n\x1a\n")))
profile=Path("tmp/week7/browser")/(stamp+"-pdf")
command=[str(browser),"--headless=new","--disable-gpu","--no-first-run","--user-data-dir="+str(profile.resolve()),"--no-pdf-header-footer","--print-to-pdf="+str((out/"rapport.pdf").resolve()),report.as_uri()]
with (out/"pdf.txt").open("w",encoding="utf-8") as log:
    try:code=subprocess.run(command,stdout=log,stderr=subprocess.STDOUT,timeout=120,creationflags=subprocess.CREATE_NO_WINDOW).returncode
    except subprocess.TimeoutExpired:code=124
results.append(dict(page="pdf",exit_code=code,file_exists=wait_for_artifact(out/"rapport.pdf",b"%PDF")))
(out/"captures.json").write_text(json.dumps(dict(captured_at=stamp,results=results),indent=2),encoding="utf-8")
print(out)

if not all(r["exit_code"]==0 and r.get("image_exists",r.get("file_exists",False)) for r in results):
    raise SystemExit("Capture incomplete; inspect captures.json and logs")
