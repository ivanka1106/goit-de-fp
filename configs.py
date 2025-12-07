"""
Конфігураційний файл для всього проєкту:
 - Kafka (SASL_PLAINTEXT)
 - MySQL (JDBC)
 - Spark
 - Унікальні префікси
"""

# --- КОНФІГУРАЦІЯ KAFKA (SASL_PLAINTEXT) ---
KAFKA_SERVER = "77.81.230.104:9092"
KAFKA_USER = "admin"
KAFKA_PASSWORD = "VawEzo1ikLtrA8Ug8THa"

# --- КОНФІГУРАЦІЯ MYSQL (JDBC) ---
MYSQL_HOST = "217.61.57.46"
MYSQL_DB = "olympic_dataset"

JDBC_URL = f"jdbc:mysql://{MYSQL_HOST}:3306/{MYSQL_DB}"
JDBC_DRIVER = "com.mysql.cj.jdbc.Driver"
JDBC_USER = "neo_data_admin"
JDBC_PASSWORD = "Proyahaxuqithab9oplp"

# --- УНІКАЛЬНИЙ ПРЕФІКС ДЛЯ НАЙМЕНУВАНЬ ---
UNIQUE_PREFIX = "ivanna_"

# Унікальні назви Kafka-топіків і таблиці MySQL sink
KAFKA_INPUT_TOPIC = f"{UNIQUE_PREFIX}athlete_results_in"       # вхідний топік з результатами івентів
KAFKA_OUTPUT_TOPIC = f"{UNIQUE_PREFIX}ml_model_features_out"   # вихідний топік з агрегованими features
MYSQL_SINK_TABLE = f"{UNIQUE_PREFIX}athlete_enriched_agg"

     # таблиця для sink у MySQL

# --- ШЛЯХ ДО JDBC-ДРАЙВЕРА ---
# Файл mysql-connector-j-8.0.32.jar має бути в корені проєкту або вказаний у spark-submit
JDBC_DRIVER_PATH = "mysql-connector-j-8.0.32.jar"

# --- Spark Streaming Control ---
MAX_OFFSETS_PER_TRIGGER = "1000"  # Контроль швидкості читання Kafka
