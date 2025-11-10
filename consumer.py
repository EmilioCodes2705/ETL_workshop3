################################################################################
# consumer.py
# Procesa mensajes Kafka, aplica modelo y guarda en MySQL sin duplicados
################################################################################

from kafka import KafkaConsumer
import json
import pandas as pd
import joblib
import mysql.connector
import re
import os
import time
import unicodedata
from dotenv import load_dotenv

# ------------------------------------------------------------------------------
# 1️⃣ Cargar variables de entorno
# ------------------------------------------------------------------------------
load_dotenv()

# ------------------------------------------------------------------------------
# 2️⃣ Cargar el modelo
# ------------------------------------------------------------------------------
model = joblib.load("model.pkl")
expected_features = list(model.feature_names_in_)
print("Características esperadas por el modelo:", expected_features)

# ------------------------------------------------------------------------------
# 3️⃣ Función de normalización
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
# 4️⃣ Mapeo extendido de columnas
# ------------------------------------------------------------------------------
feature_map = {
    "economy": "economy..gdp.per.capita.",
    "economy.gdp.per.capita": "economy..gdp.per.capita.",
    "gdp.per.capita": "economy..gdp.per.capita.",
    "family": "social.support",
    "social.support": "social.support",
    "health.life.expectancy": "health..life.expectancy.",
    "healthy.life.expectancy": "health..life.expectancy.",
    "life.expectancy": "health..life.expectancy.",
    "trust.government.corruption": "trust..government.corruption.",
    "perceptions.of.corruption": "trust..government.corruption.",
    "freedom": "freedom",
    "freedom.to.make.life.choices": "freedom",
    "generosity": "generosity",
    "happiness.score": "happiness.score",
    "score": "happiness.score",
    "ladder.score": "happiness.score"
}

# ------------------------------------------------------------------------------
# 5️⃣ Conexión a MySQL
# ------------------------------------------------------------------------------
def get_connection():
    return mysql.connector.connect(
        host=os.getenv("MYSQL_HOST"),
        user=os.getenv("MYSQL_USER"),
        password=os.getenv("MYSQL_PASSWORD"),
        database=os.getenv("MYSQL_DB")
    )

# ------------------------------------------------------------------------------
# 6️⃣ Limpieza opcional al iniciar (solo si se ejecuta directamente)
# ------------------------------------------------------------------------------
def reset_database():
    try:
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute("SET FOREIGN_KEY_CHECKS = 0;")
        cursor.execute("TRUNCATE TABLE fact_predictions;")
        cursor.execute("TRUNCATE TABLE fact_happiness;")
        cursor.execute("TRUNCATE TABLE dim_country;")
        cursor.execute("SET FOREIGN_KEY_CHECKS = 1;")
        conn.commit()
        print("🧹 Base de datos limpiada antes de iniciar el consumer.")
    except Exception as e:
        print(f"⚠️ No se pudo limpiar la base: {e}")
    finally:
        if conn.is_connected():
            cursor.close()
            conn.close()

if __name__ == "__main__":
    reset_database()

# ------------------------------------------------------------------------------
# 7️⃣ Configurar Kafka Consumer
# ------------------------------------------------------------------------------
consumer = KafkaConsumer(
    'happiness_2015_topic', 'happiness_2016_topic', 'happiness_2017_topic',
    'happiness_2018_topic', 'happiness_2019_topic',
    bootstrap_servers=['localhost:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("\n✅ Consumer conectado. Escuchando mensajes...\n")

TIMEOUT = 15
last_msg_time = time.time()

# ------------------------------------------------------------------------------
# 8️⃣ Variables para control de duplicados
# ------------------------------------------------------------------------------
processed_records = set()

# ------------------------------------------------------------------------------
# 9️⃣ Procesar mensajes
# ------------------------------------------------------------------------------
for msg in consumer:
    last_msg_time = time.time()
    topic = msg.topic
    year = topic.split('_')[1]
    data = msg.value

    # Detectar país de forma flexible
    country = (
        data.get('country')
        or data.get('Country')
        or data.get('country.or.region')
        or data.get('Country.or.region')
        or data.get('location')
        or data.get('Location')
        or "Unknown"
    )

    # Crear clave única país + año
    record_key = f"{country}_{year}"
    if record_key in processed_records:
        print(f"⚠️ Registro duplicado detectado en streaming: {record_key} (omitido)")
        continue
    processed_records.add(record_key)

    # Normalizar y mapear campos
    clean_data = {}
    for k, v in data.items():
        norm = normalize_name(k)
        norm = norm.replace("..", ".")
        mapped = feature_map.get(norm, norm)
        clean_data[mapped] = v

    # Completar columnas esperadas
    for f in expected_features:
        if f not in clean_data:
            clean_data[f] = 0

    # Convertir a float limpio
    for key, val in clean_data.items():
        try:
            val_str = str(val).strip().replace('"', '').replace(',', '.')
            clean_data[key] = float(val_str) if val_str not in ["", "nan", "None"] else 0
        except:
            clean_data[key] = 0

    X = pd.DataFrame([[clean_data.get(f, 0) for f in expected_features]], columns=expected_features)
    try:
        pred = float(model.predict(X)[0])
    except Exception as e:
        print(f"⚠️ Error al predecir {country} ({year}): {e}")
        continue

    # ------------------------------------------------------------------------------
    # 10️⃣ Insertar en la base
    # ------------------------------------------------------------------------------
    try:
        conn = get_connection()
        cursor = conn.cursor()

        cursor.execute("SELECT id_country FROM dim_country WHERE country_name = %s", (country,))
        row = cursor.fetchone()
        if row:
            id_country = row[0]
        else:
            cursor.execute("INSERT INTO dim_country (country_name) VALUES (%s)", (country,))
            conn.commit()
            id_country = cursor.lastrowid

        cursor.execute("""
            SELECT id_happiness FROM fact_happiness
            WHERE id_country = %s AND year = %s
        """, (id_country, int(year)))
        existing = cursor.fetchone()
        if existing:
            print(f"⚠️ Registro duplicado omitido en DB: {country} ({year})")
            conn.close()
            continue

        cursor.execute("""
            INSERT INTO fact_happiness (
                id_country, year, happiness_score, economy_gdp_per_capita,
                social_support, life_expectancy, freedom, corruption, generosity
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (
            id_country,
            int(year),
            clean_data.get("happiness.score", 0),
            clean_data.get("economy..gdp.per.capita.", 0),
            clean_data.get("social.support", 0),
            clean_data.get("health..life.expectancy.", 0),
            clean_data.get("freedom", 0),
            clean_data.get("trust..government.corruption.", 0),
            clean_data.get("generosity", 0)
        ))
        conn.commit()
        id_happiness = cursor.lastrowid

        cursor.execute("""
            INSERT INTO fact_predictions (id_happiness, predicted_score, model_version)
            VALUES (%s, %s, %s)
        """, (id_happiness, pred, "1.0"))
        conn.commit()

        print(f"💾 {country} ({year}) → Predicción: {pred:.3f}")

    except Exception as e:
        print(f"⚠️ Error insertando en base de datos: {e}")

    finally:
        if conn.is_connected():
            cursor.close()
            conn.close()

    if time.time() - last_msg_time > TIMEOUT:
        print(f"\n[END] No se recibieron mensajes en los últimos {TIMEOUT}s. Cerrando consumer...")
        break

consumer.close()
print("[OK] Consumer finalizado correctamente.")
