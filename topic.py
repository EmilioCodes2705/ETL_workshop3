################################################################################
# create_topics.py
# Crea los tópicos de Kafka para cada año del proyecto
################################################################################

from kafka import KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError, NoBrokersAvailable

# Lista de años según tus datasets
YEARS = [2015, 2016, 2017, 2018, 2019]

# Servidor Kafka
KAFKA_SERVER = "localhost:9092"

def create_topics():
    try:
        print(f"🔌 Conectando a Kafka en {KAFKA_SERVER}...")
        admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_SERVER)

        existing_topics = admin_client.list_topics()
        print(f"📋 Tópicos existentes: {list(existing_topics)}\n")

        for year in YEARS:
            topic_name = f"happiness_{year}_topic"
            if topic_name not in existing_topics:
                topic = NewTopic(
                    name=topic_name,
                    num_partitions=1,          # Puedes aumentar si quieres paralelismo
                    replication_factor=1       # 1 si solo tienes un broker
                )
                try:
                    admin_client.create_topics([topic])
                    print(f"✅ Tópico creado: {topic_name}")
                except TopicAlreadyExistsError:
                    print(f"⚠️  El tópico {topic_name} ya existe.")
            else:
                print(f"➡️  El tópico {topic_name} ya existía, omitido.")

        admin_client.close()
        print("\n🎯 Todos los tópicos creados o verificados correctamente.")

    except NoBrokersAvailable:
        print("❌ No se pudo conectar con el servidor Kafka.")
        print("👉 Asegúrate de haber iniciado Kafka con:")
        print("   bin/zookeeper-server-start.sh config/zookeeper.properties")
        print("   bin/kafka-server-start.sh config/server.properties")

    except Exception as e:
        print(f"⚠️ Error inesperado: {e}")

if __name__ == "__main__":
    create_topics()
