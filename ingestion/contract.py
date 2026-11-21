"""Versioned, PII-free event contract shared by producer and verification consumer."""
import json
import math
from datetime import datetime, timezone
from pathlib import Path

from jsonschema import Draft202012Validator

SCHEMA = json.loads((Path(__file__).parent / 'schemas/order_event.schema.json').read_text(encoding='utf-8'))
VALIDATOR = Draft202012Validator(SCHEMA)
NUMBERS = ('actual_shipping_days', 'scheduled_shipping_days', 'delay_days', 'delay_hours')
BUSINESS_FIELDS = tuple(k for k in SCHEMA['properties'] if k not in ('ingestion_time', '_metadata'))


class InvalidEvent(ValueError):
    """Only safe field names and rule names, never supplied values."""


def validate_event(event):
    errors = sorted(VALIDATOR.iter_errors(event), key=lambda e: str(list(e.path)))
    if errors:
        error = errors[0]
        field = '.'.join(map(str, error.path)) or 'event'
        if error.validator == 'required' and isinstance(event, dict):
            missing = sorted(set(SCHEMA['required']) - set(event))
            if missing:
                raise InvalidEvent('event: missing required fields: ' + ', '.join(missing))
        if field.split('.')[0] not in SCHEMA['properties']:
            field = 'event'
        raise InvalidEvent(f'{field}: schema/{error.validator}')
    if event['late_delivery_risk'] is not None and type(event['late_delivery_risk']) is not int:
        raise InvalidEvent('late_delivery_risk: expected JSON integer token')
    if event['event_id'] != 'dataco-order-' + event['order_id']:
        raise InvalidEvent('event_id: inconsistent identifier')
    for field in ('event_time', 'order_time', 'shipping_time', 'ingestion_time'):
        value = event.get(field)
        if value is None:
            continue
        try:
            parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
            if 'T' not in value:
                raise ValueError()
            if field == 'ingestion_time' and (parsed.utcoffset() is None or parsed.utcoffset().total_seconds() != 0):
                raise ValueError()
        except ValueError:
            raise InvalidEvent(f'{field}: invalid timestamp') from None
    for field in NUMBERS:
        if event[field] is not None and not math.isfinite(event[field]):
            raise InvalidEvent(f'{field}: non-finite number')
    actual, scheduled = event['actual_shipping_days'], event['scheduled_shipping_days']
    days, hours = event['delay_days'], event['delay_hours']
    if actual is not None and scheduled is not None and days is not None:
        if not math.isclose(days, actual - scheduled, rel_tol=1e-9, abs_tol=1e-9):
            raise InvalidEvent('delay_days: inconsistent shipping durations')
    if days is not None and hours is not None:
        if not math.isclose(hours, days * 24, rel_tol=1e-9, abs_tol=1e-9):
            raise InvalidEvent('delay_hours: inconsistent delay_days')
    if event['shipping_time'] is not None:
        shipping = datetime.fromisoformat(event['shipping_time'].replace('Z', '+00:00'))
        timestamp = datetime.fromisoformat(event['event_time'].replace('Z', '+00:00'))
        if shipping != timestamp:
            raise InvalidEvent('event_time: differs from shipping_time')
        if event['order_time'] is not None:
            order = datetime.fromisoformat(event['order_time'].replace('Z', '+00:00'))
            if (shipping.utcoffset() is None) != (order.utcoffset() is None):
                raise InvalidEvent('order_time: incompatible timezone with shipping_time')
            if order > shipping:
                raise InvalidEvent('shipping_time: precedes order_time')
    try:
        return json.dumps(event, ensure_ascii=False, allow_nan=False, separators=(',', ':'))
    except (ValueError, TypeError):
        raise InvalidEvent('event: not JSON serializable') from None


def prepare_event(row, now=None):
    # Allowlist: customer/address/payment columns never leave the CSV reader.
    event = {field: row.get(field) for field in BUSINESS_FIELDS}
    for field, value in event.items():
        if isinstance(value, str):
            event[field] = value.strip() or None
    if event.get('order_id') and not event.get('event_id'):
        event['event_id'] = 'dataco-order-' + event['order_id']
    for field in (*NUMBERS, 'late_delivery_risk'):
        value = event[field]
        if value is not None:
            try:
                if isinstance(value, bool) or (field == 'late_delivery_risk' and isinstance(value, float) and not value.is_integer()):
                    raise ValueError()
                event[field] = int(value) if field == 'late_delivery_risk' else float(value)
            except (ValueError, TypeError, OverflowError):
                raise InvalidEvent(f'{field}: invalid numeric value') from None
    event['ingestion_time'] = now or datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
    event['_metadata'] = {'schema_version': '1.0', 'source': 'dataco-historical-replay'}
    validate_event(event)
    return event
