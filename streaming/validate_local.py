
import pandas as pd
from pathlib import Path

# 1. Chemins des fichiers
INPUT_FILE = Path("ingestion/data/processed/events.csv")
OUTPUT_DIR = Path("streaming/output")
OUTPUT_FILE = OUTPUT_DIR / "events_clean.parquet"

# 2. Lire les données
print("Lecture des données...")
df = pd.read_csv(INPUT_FILE)

print("Nombre de lignes initial :", len(df))

# 3. Vérifier les colonnes attendues
required_columns = [
    "order_id",
    "order_time",
    "shipping_time",
    "actual_shipping_days",
    "scheduled_shipping_days",
    "late_delivery_risk",
    "delivery_status",
    "shipping_mode",
    "destination_country",
    "destination_region",
    "market",
    "event_id",
    "event_time",
    "delay_days",
    "delay_hours"
]

missing_columns = set(required_columns) - set(df.columns)

if missing_columns:
    raise ValueError(f"Colonnes manquantes : {missing_columns}")

# 4. Garder uniquement les colonnes attendues
df = df[required_columns].copy()

# 5. Convertir les dates
date_columns = ["order_time", "shipping_time", "event_time"]

for column in date_columns:
    df[column] = pd.to_datetime(
        df[column],
        errors="coerce"
    )

# 6. Convertir les colonnes numériques
numeric_columns = [
    "order_id",
    "actual_shipping_days",
    "scheduled_shipping_days",
    "late_delivery_risk",
    "delay_days",
    "delay_hours"
]

for column in numeric_columns:
    df[column] = pd.to_numeric(
        df[column],
        errors="coerce"
    )

# 7. Supprimer les événements invalides
df = df.dropna(
    subset=["event_id", "order_id", "event_time"]
)

# 8. Supprimer les événements en double
df = df.drop_duplicates(
    subset=["event_id"],
    keep="last"
)

# 9. Trier par date d'événement
df = df.sort_values("event_time")

# 10. Enregistrer au format Parquet
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

df.to_parquet(
    OUTPUT_FILE,
    index=False
)

# 11. Afficher le résultat
print("\nNettoyage terminé.")
print("Nombre de lignes après nettoyage :", len(df))
print("Nombre de colonnes :", len(df.columns))
print("Fichier Parquet créé :", OUTPUT_FILE)
print("\nTypes des colonnes :")
print(df.dtypes)
