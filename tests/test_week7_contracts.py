import copy
import json
from pathlib import Path
import pytest
from integration.common import identifier, payload_reason, business_fingerprint

@pytest.fixture
def event():
    return json.loads(Path("ingestion/fixtures/week5/valid_100.jsonl").read_text().splitlines()[0])

@pytest.mark.parametrize("bad",["../other", "a/b", "", "run id", "a;drop", "x"*81])
def test_run_paths_cannot_escape_own_checkpoint(bad):
    with pytest.raises(ValueError):identifier(bad)

def test_contract_reason_does_not_copy_unknown_payload(event):
    event["secret"]="do-not-archive-this-value"
    reason=payload_reason(json.dumps(event))
    assert reason is not None and "do-not-archive" not in reason

@pytest.mark.parametrize("raw",[None,"{bad", "null", "[]", "true"])
def test_bad_json_is_quarantinable(raw):
    assert payload_reason(raw) is not None

def test_business_identity_ignores_replay_time_and_metadata(event):
    replay=copy.deepcopy(event)
    replay["ingestion_time"]="2026-12-04T00:00:00Z"
    replay["_metadata"]={"schema_version":"1.0", "source":"dataco-historical-replay"}
    assert business_fingerprint(event)==business_fingerprint(replay)

def test_business_conflict_changes_fingerprint(event):
    changed=copy.deepcopy(event);changed["destination_country"]="changed"
    assert business_fingerprint(event)!=business_fingerprint(changed)

def test_original_fixture_accepted(event):
    assert payload_reason(json.dumps(event)) is None


def test_numeric_json_representations_have_same_business_identity(event):
    alternate=copy.deepcopy(event)
    event["delay_days"]=0
    alternate["delay_days"]=-0.0
    event["scheduled_shipping_days"]=3
    alternate["scheduled_shipping_days"]=3.0
    assert business_fingerprint(event)==business_fingerprint(alternate)
