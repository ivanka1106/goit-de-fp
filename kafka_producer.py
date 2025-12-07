"""
mysql_to_kafka_producer.py

Етап 3 завдання:
 - Читаємо з MySQL таблицю olympic_dataset.athlete_event_results
 - Формуємо JSON (athlete_id, competition_time, sport, medal)
 - Відправляємо записи у Kafka-топік KAFKA_INPUT_TOPIC
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType

from configs import (
    JDBC_URL,
    JDBC_DRIVER,
    JDBC_USER,
    JDBC_PASSWORD,
    JDBC_DRIVER_PATH,
    KAFKA_SERVER,
    KAFKA_INPUT_TOPIC,
    KAFKA_USER,
    KAFKA_PASSWORD,
)

# --- JAAS для SASL_PLAINTEXT ---
JAAS_CONFIG = (
    'org.apache.kafka.common.security.plain.PlainLoginModule required '
    f'username="{KAFKA_USER}" password="{KAFKA_PASSWORD}";'
)

# =========================
# SparkSession
# =========================
spark = (
    SparkSession.builder
    .appName("Ivanna-MySQL-to-Kafka-Producer")
    .config("spark.jars", JDBC_DRIVER_PATH)   # MySQL драйвер
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"
    )
    .getOrCreate()
)


spark.sparkContext.setLogLevel("WARN")

print("✅ SparkSession створено.")
print("➡️ Завантаження athlete_event_results з MySQL...")

# =========================
# ЧИТАННЯ З MySQL
# =========================

events_df = (
    spark.read
    .format("jdbc")
    .option("url", JDBC_URL)
    .option(
        "dbtable",
        "(SELECT "
        "athlete_id, "
        "UNIX_TIMESTAMP() AS competition_time, "  # ⬅️ додаємо штучний competition_time
        "sport, "
        "medal "
        "FROM athlete_event_results) AS ev"
    )
    .option("user", JDBC_USER)
    .option("password", JDBC_PASSWORD)
    .option("driver", JDBC_DRIVER)
    .load()
)


print(f"✅ Завантажено {events_df.count()} рядків із athlete_event_results.")
events_df.show(5, truncate=False)

# Нормалізуємо типи
events_clean = (
    events_df
    .withColumn("athlete_id", F.col("athlete_id").cast(IntegerType()))
    .withColumn("competition_time", F.col("competition_time").cast(LongType()))
    .withColumn("sport", F.col("sport").cast(StringType()))
    .withColumn("medal", F.col("medal").cast(StringType()))
)


# Формуємо JSON для Kafka
kafka_df = (
    events_clean
    .selectExpr(
        "CAST(athlete_id AS STRING) AS key",
        "to_json(struct(athlete_id, competition_time, sport, medal)) AS value"
    )
)

print(f"➡️ Надсилаємо події в Kafka topic '{KAFKA_INPUT_TOPIC}' ...")

(
    kafka_df
    .write
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVER)
    .option("topic", KAFKA_INPUT_TOPIC)
    .option("kafka.security.protocol", "SASL_PLAINTEXT")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", JAAS_CONFIG)
    .save()
)

print(f"✅ Дані з athlete_event_results відправлено в Kafka topic '{KAFKA_INPUT_TOPIC}'.")

spark.stop()
print("🏁 Продюсер завершив роботу.")
