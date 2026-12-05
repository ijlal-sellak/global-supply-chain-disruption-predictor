import hashlib
import json
import os
import re
from pathlib import Path


def identifier(value):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}", value):
        raise ValueError("Use a simple unique run/model identifier")
    return value


def connection():
    import psycopg2
    return psycopg2.connect(host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "supply_chain_db"),
        user=os.getenv("POSTGRES_USER", "supply_user"),
        password=os.environ["POSTGRES_PASSWORD"], connect_timeout=15)


def write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False, default=str) + "\n", encoding="utf-8")


def payload_reason(raw):
    from ingestion.contract import validate_event, InvalidEvent
    try:
        value = json.loads(raw)
        validate_event(value)
        return None
    except InvalidEvent as error:
        return str(error)
    except (ValueError, TypeError, OverflowError):
        return "event: invalid JSON or incompatible types"


def business_fingerprint(event):
    from ingestion.contract import BUSINESS_FIELDS, NUMBERS
    body = {k:event.get(k) for k in BUSINESS_FIELDS}
    for field in NUMBERS:
        if body[field] is not None:
            body[field] = float(body[field]) if body[field] else 0.0
    return hashlib.sha256(json.dumps(body,sort_keys=True,ensure_ascii=False,allow_nan=False).encode()).hexdigest()
