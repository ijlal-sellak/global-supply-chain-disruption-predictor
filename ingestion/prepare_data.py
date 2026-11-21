"""Prepare DataCo historical CSV for reproducible Kafka replay (no PII)."""
from pathlib import Path
import argparse
import pandas as pd

COLS = {"Order Id": "order_id", "order date (DateOrders)": "order_time", "shipping date (DateOrders)": "shipping_time", "Days for shipping (real)": "actual_shipping_days", "Days for shipment (scheduled)": "scheduled_shipping_days", "Late_delivery_risk": "late_delivery_risk", "Delivery Status": "delivery_status", "Shipping Mode": "shipping_mode", "Order Country": "destination_country", "Order Region": "destination_region", "Market": "market"}

def prepare(input_path, output_path, limit=None):
    df = pd.read_csv(input_path, encoding="latin-1", low_memory=False)
    needed = list(COLS)
    missing = sorted(set(needed) - set(df.columns))
    if missing:
        raise ValueError(f"Dataset columns absent: {missing}\nAvailable: {list(df.columns)}")
    df = df[needed].rename(columns=COLS).copy()
    for col in ["order_time", "shipping_time"]:
        df[col] = pd.to_datetime(df[col], errors="coerce")
    for col in ["actual_shipping_days", "scheduled_shipping_days", "late_delivery_risk"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.dropna(subset=["order_id", "shipping_time", "actual_shipping_days", "scheduled_shipping_days"])
    # DataCo may contain multiple order-item rows: aggregate at the order level, retain one event/order.
    df = df.sort_values("shipping_time").drop_duplicates(subset=["order_id"], keep="first")
    df["order_id"] = df["order_id"].astype('int64').astype(str)
    df["event_id"] = df["order_id"].map(lambda x: f"dataco-order-{x}")
    df["event_time"] = df["shipping_time"].dt.strftime("%Y-%m-%dT%H:%M:%S")
    df["order_time"] = df["order_time"].dt.strftime("%Y-%m-%dT%H:%M:%S")
    df["shipping_time"] = df["event_time"]
    df["delay_days"] = (df["actual_shipping_days"] - df["scheduled_shipping_days"]).astype(float)
    df["delay_hours"] = df["delay_days"] * 24.0
    df["late_delivery_risk"] = df["late_delivery_risk"].fillna(0).astype(int)
    df = df.sort_values(["event_time", "event_id"])
    if limit is not None: df = df.head(limit)
    output_path = Path(output_path); output_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(output_path, index=False, encoding="utf-8")
    print(f"OK prepared rows={len(df)} distinct orders={df.order_id.nunique()} output={output_path}")
    print("Columns:", list(df.columns))
    print("Late risk fraction:", round(float(df.late_delivery_risk.mean()),4) if len(df) else 'N/A')
    return df

if __name__ == '__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--input', default='ingestion/data/raw/DataCoSupplyChainDataset.csv')
    parser.add_argument('--output', default='ingestion/data/processed/events.csv')
    parser.add_argument('--limit', type=int, default=None)
    a=parser.parse_args();prepare(a.input,a.output,a.limit)
