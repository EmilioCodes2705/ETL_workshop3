################################################################################
# main.py
# Orquesta el flujo completo del ETL Workshop 3
# 1. Inicializa y verifica la base de datos MySQL
# 2. Entrena el modelo y guarda model.pkl
# 3. Crea/verifica los tópicos de Kafka
# 4. Inicia producer y consumer en paralelo
################################################################################

import subprocess
import threading
import time
import sys
import os
from kafka import KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError, NoBrokersAvailable
import mysql.connector
from dotenv import load_dotenv

# ------------------------------------------------------------------------------
# 1️⃣ Cargar variables de entorno
# ------------------------------------------------------------------------------
load_dotenv()

# ------------------------------------------------------------------------------
# 2️⃣ Funciones auxiliares
# ------------------------------------------------------------------------------
def get_connection():
    """Verifica la conexión a MySQL."""
    return mysql.connector.connect(
        host=os.getenv("MYSQL_HOST"),
        user=os.getenv("MYSQL_USER"),
        password=os.getenv("MYSQL_PASSWORD"),
        database=os.getenv("MYSQL_DB")
    )

def run_script(script_name):
    """Ejecuta un script Python y muestra su salida."""
    print(f"\n[RUN] Ejecutando {script_name}...\n")
    result = subprocess.run(["python", script_name], capture_output=True, text=True)
    print(result.stdout)
    if result.stderr:
        print(f"⚠️ Errores o advertencias en {script_name}:\n{result.stderr}")

def ensure_kafka_topics(years, server="localhost:9092"):
    """Crea los tópicos Kafka si no existen."""
    try:
        print(f"\n🔌 Conectando al servidor Kafka ({server})...")
        admin = KafkaAdminClient(bootstrap_servers=server)
        existing = admin.list_topics()

        for year in years:
            topic_name = f"happiness_{year}_topic"
            if topic_name not in existing:
                admin.create_topics([NewTopic(name=topic_name, num_partitions=1, replication_factor=1)])
                print(f"[NEW] Tópico creado: {topic_name}")
            else:
                print(f"[OK] Tópico existente: {topic_name}")

        admin.close()
        print("\n[OK] Verificación de tópicos completada con éxito.")
    except NoBrokersAvailable:
        print("❌ No se pudo conectar con Kafka. Asegúrate de que está corriendo.")
        sys.exit(1)

def start_producer():
    subprocess.run([sys.executable, "producer.py"], check=True)

def start_consumer():
    subprocess.run([sys.executable, "consumer.py"], check=True)

# ------------------------------------------------------------------------------
# 3️⃣ Flujo principal
# ------------------------------------------------------------------------------
if __name__ == "__main__":
    print("===============================================")
    print("      ETL WORKSHOP 3 - PIPELINE COMPLETO")
    print("===============================================")

    # Paso 1. Verificar base de datos
    try:
        print("\n[START] Inicializando base de datos...")
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM dim_country")
        count = cursor.fetchone()[0]  # ← CORRECCIÓN: consumir el resultado
        print(f"[OK] Base de datos inicializada correctamente. Países en la base: {count}")
    except Exception as e:
        print(f"❌ Error al conectar con MySQL: {e}")
        sys.exit(1)
    finally:
        try:
            if conn.is_connected():
                cursor.close()
                conn.close()
        except Exception:
            pass

    # Paso 2. Entrenar modelo global
    run_script("train_model.py")

    # Paso 3. Crear/verificar tópicos
    YEARS = [2015, 2016, 2017, 2018, 2019]
    ensure_kafka_topics(YEARS)

    # Paso 4. Iniciar flujo Kafka
    print("\n[START] Iniciando flujo de streaming Kafka...\n")
    print("👉 Presiona Ctrl+C en cualquier momento para detener el proceso\n")

    consumer_thread = threading.Thread(target=start_consumer)
    producer_thread = threading.Thread(target=start_producer)

    consumer_thread.start()
    time.sleep(3)
    producer_thread.start()

    # Esperar finalización de ambos procesos
    producer_thread.join()
    print("\n[OK] Producer finalizó. Esperando cierre del consumer...\n")

    consumer_thread.join(timeout=60)

    print("\n✅ Flujo completo ejecutado correctamente.")
