# Proposed event contract — confirm with members 1, 3, 4
Topic: `supply_chain_events` (JSON UTF-8). Message key: `event_id`. Sample file: `ingestion/data/processed/events_sample.csv`.

* `event_id`: string, one event per **Order Id**; multiple DataCo order-item rows reduced to the first by shipping timestamp.
* `order_id`: string; `event_time`: ISO local time string from DataCo shipping time (timezone not specified); `ingestion_time`: UTC now.
* `order_time`, `shipping_time`: ISO date strings (historical local time; source timezone unspecified).
* `actual_shipping_days`, `scheduled_shipping_days`, `delay_days`, `delay_hours`: numbers.
* `late_delivery_risk`: integer 0 or 1; `delivery_status`, `shipping_mode`, `destination_country`, `destination_region`, `market`: strings.

**Semantics warnings:** DataCo does not provide actual port disruptions, ship tracking, or live shipment events. `delay_hours` = difference of shipping days, not a measured actual arrival timestamp. `late_delivery_risk` is historical outcome / target, not a valid predictor known at shipping creation. `event_time` is a preserved source timestamp, not when Kafka message was ingested. `Shipping Mode` is a service level and must not be represented as sea/air/rail. Avoid leaking `Delivery Status` or actual days into predictive features for an advance-risk model.

**Contract decision:** Existing prior draft used `shipment_id`, `origin_country`, `transport_mode`, `disruption_type`. Those fields are not available as stated in DataCo. We use true DataCo fields instead and must update streaming/batch modules accordingly; do NOT fabricate fields.
