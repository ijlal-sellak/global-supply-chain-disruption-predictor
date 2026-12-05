"""Run a command with a timeout and preserve actual stdout/stderr/exit status."""
import argparse
import json
import subprocess
from pathlib import Path
from datetime import datetime,timezone
p=argparse.ArgumentParser();p.add_argument('--name',required=True);p.add_argument('--timeout',type=int,default=600);p.add_argument('command',nargs=argparse.REMAINDER)
a=p.parse_args();cmd=a.command[1:] if a.command[:1]==['--'] else a.command
root=Path('docs/week7/evidence');root.mkdir(parents=True,exist_ok=True)
out=root/(a.name+'.txt');meta=root/(a.name+'.json')
if out.exists() or meta.exists():raise FileExistsError('Choose a new evidence name')
start=datetime.now(timezone.utc).isoformat()
with out.open('w',encoding='utf-8') as log:
    try:
        r=subprocess.run(cmd,stdout=log,stderr=subprocess.STDOUT,timeout=a.timeout)
        code=r.returncode
    except subprocess.TimeoutExpired:code=124;log.write('\nTIMEOUT: command exceeded configured duration\n')
meta.write_text(json.dumps(dict(command=cmd,started=start,finished=datetime.now(timezone.utc).isoformat(),exit_code=code),indent=2),encoding='utf-8')
print(json.dumps(dict(evidence=str(out),exit_code=code)))
raise SystemExit(code)
