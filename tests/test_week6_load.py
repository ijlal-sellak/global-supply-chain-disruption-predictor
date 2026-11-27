"""Heavy load is opt-in independently of integration tests."""
import os
import pytest
from ingestion.benchmark import parser, run_benchmark


@pytest.mark.skipif(os.getenv('WEEK6_LOAD') != '1', reason='Opt-in WEEK6_LOAD=1 and INGESTION_INPUT')
def test_real_50000(tmp_path):
    args = parser().parse_args(['--input', os.environ['INGESTION_INPUT'], '--records', '50000',
                               '--output', str(tmp_path / 'load.json')])
    assert run_benchmark(args)['status'] == 'passed'
