################################################################################
# producer.py
# Envía datasets JSON a Kafka, garantizando claves únicas por país y año
################################################################################

from kafka import KafkaProducer
import json
import pandas as pd
import os
import time
import re
import unicodedata

# ------------------------------------------------------------------------------
# 1️⃣ Función de normalización
# ------------------------------------------------------------------------------
def normalize_name(name: str) -> str:
    if not isinstance(name, str):
        return ""
    name = name.lower().strip()
    name = ''.join(c for c in unicodedata.normalize('NFD', name)
                   if unicodedata.category(c) != 'Mn')
    name = re.sub(r"[^a-z0-9.]+", ".", name)
    name = re.sub(r"\.\.+", ".", name)
    name = name.strip(".")
    return name

# ------------------------------------------------------------------------------
# 2️⃣ Configuración del productor
# ------------------------------------------------------------------------------
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8')
)

# ------------------------------------------------------------------------------
# 3️⃣ Archivos CSV originales
# ------------------------------------------------------------------------------
datasets = {
    2015: "data/2015.csv",
    2016: "data/2016.csv",
    2017: "data/2017.csv",
    2018: "data/2018.csv",
    2019: "data/2019.csv"
}

# ------------------------------------------------------------------------------
# 4️⃣ Convertir CSV a JSON limpio (solo una vez)
# ------------------------------------------------------------------------------
for year, path in datasets.items():
    json_path = f"data/{year}.json"
    if not os.path.exists(path):
        print(f"⚠️ Archivo no encontrado: {path}")
        continue

    if not os.path.exists(json_path):
        print(f"[BUILD] Generando archivo JSON limpio para {year}...")
        df = pd.read_csv(path, sep=None, engine="python")
        df.columns = [normalize_name(c) for c in df.columns]
        df = df.fillna(0)
        df.to_json(json_path, orient="records", force_ascii=False, indent=2)
        print(f"[OK] Archivo {json_path} generado ({len(df)} registros)")

# ------------------------------------------------------------------------------
# 5️⃣ Enviar registros JSON a Kafka con clave país + año
# ------------------------------------------------------------------------------
for year, _ in datasets.items():
    json_path = f"data/{year}.json"
    if not os.path.exists(json_path):
        continue

    with open(json_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    topic_name = f"happiness_{year}_topic"
    total = len(data)
    print(f"[SEND] Enviando {total} registros del año {year} al tópico {topic_name}")

    for i, record in enumerate(data):
        # Detectar país de manera flexible
        country_key = str(
            record.get("Country")
            or record.get("country")
            or record.get("Country or region")
            or record.get("country.or.region")
            or record.get("Location")
            or record.get("location")
            or "Unknown"
        )
        key = f"{country_key}_{year}"
        producer.send(topic_name, key=key.encode("utf-8"), value=record)

        if (i + 1) % 10 == 0 or (i + 1) == total:
            print(f"[INFO] {year}: Enviados {i+1}/{total} ({(i+1)/total:.1%})")
        time.sleep(0.01)

    producer.flush()
    print(f"[OK] {year}: {total} registros enviados correctamente.\n")

print("\n✅ Todos los datasets enviados a Kafka sin duplicaciones.")
