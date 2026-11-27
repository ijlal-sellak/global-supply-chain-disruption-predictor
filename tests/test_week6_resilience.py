"""Destructive-to-test-broker actions require a separate explicit opt-in."""
import os
import json
from pathlib import Path
import subprocess
import sys
import pytest


@pytest.mark.skipif(os.getenv('WEEK6_FAULTS') != '1', reason='Opt-in WEEK6_FAULTS=1 on isolated broker')
def test_isolated_broker_recovery():
    subprocess.run([sys.executable, '-m', 'ingestion.resilience', '--execute-isolated-faults'],
                   check=True, timeout=480)
    results = json.loads(Path('docs/week6/member2/results/resilience_results.json').read_text())
    assert len(results) == 3 and all(r['status'] == 'passed' for r in results)
