
import pandas as pd
import json
import os
import time

INPUT_FILE = "ingestion/data/processed/events.csv"
OUTPUT_DIR = "streaming/input"

os.makedirs(OUTPUT_DIR, exist_ok=True)

# Lire les données CSV
df = pd.read_csv(INPUT_FILE)

# Prendre les 100 premiers événements pour le test
df = df.head(100)

print("Début de la génération des événements...")

for index, row in df.iterrows():

    event = row.to_dict()

    # Ajouter l'heure d'ingestion
    event["ingestion_time"] = (
        pd.Timestamp.now(tz="UTC").isoformat()
    )

    # Créer un fichier JSON par événement
    file_path = os.path.join(
        OUTPUT_DIR,
        f"event_{index}.json"
    )

    with open(file_path, "w", encoding="utf-8") as file:
        json.dump(event, file, ensure_ascii=False)

    print(f"Événement {index + 1}/100 créé")

    time.sleep(1)

print("Génération terminée.")
