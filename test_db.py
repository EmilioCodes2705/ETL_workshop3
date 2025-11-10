from dotenv import load_dotenv
import mysql.connector
import os

load_dotenv()

conn = None
try:
    conn = mysql.connector.connect(
        host=os.getenv("MYSQL_HOST"),
        user=os.getenv("MYSQL_USER"),
        password=os.getenv("MYSQL_PASSWORD"),
        database=os.getenv("MYSQL_DB")
    )
    if conn.is_connected():
        print("✅ Conexión exitosa a MySQL")
except Exception as e:
    print("❌ Error de conexión:", e)
finally:
    if conn and conn.is_connected():
        conn.close()
