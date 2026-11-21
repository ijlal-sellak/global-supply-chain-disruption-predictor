import pandas as pd
import os

os.makedirs("batch/output", exist_ok=True)

mock = pd.DataFrame({
    "event_id": ["EVT001", "EVT002", "EVT003", "EVT004"],
    "order_id": ["ORD001", "ORD002", "ORD003", "ORD004"],
    "delay_hours": [12.5, 0.0, 48.0, 24.0],
    "destination_country": ["Morocco", "France", "Morocco", "Spain"],
    "shipping_mode": ["Standard Class", "First Class", "Standard Class", "Second Class"],
    "late_delivery_risk": [1, 0, 1, 1]
})

mock.to_parquet("batch/output/mock_silver.parquet", index=False)
print("Faux fichier de test créé avec succès !")