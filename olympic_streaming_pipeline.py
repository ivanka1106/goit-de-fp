"""


End-to-End Streaming Pipeline:

Етап 1–2: Зчитати фізичні дані атлетів (athlete_bio) з MySQL і відфільтрувати height/weight.
Етап 3: Зчитати результати змагань з Kafka-топіка KAFKA_INPUT_TOPIC (JSON -> колонки).
Етап 4: JOIN результатів з біо-даними по athlete_id.
Етап 5: Знайти середній зріст/вагу по sport, medal_type, gender, origin_country + timestamp.
Етап 6: foreachBatch:
   a) запис у вихідний Kafka-топік KAFKA_OUTPUT_TOPIC,
   b) запис у MySQL таблицю MYSQL_SINK_TABLE.
"""

import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    when,
    current_timestamp,
    to_json,
    struct,
    from_json,
    trim,
    regexp_replace,
    avg,
    count,
    lower,
    round as F_round,
)


from configs import (
    JDBC_URL,
    JDBC_DRIVER,
    JDBC_USER,
    JDBC_PASSWORD,
    JDBC_DRIVER_PATH,
    KAFKA_SERVER,
    KAFKA_USER,
    KAFKA_PASSWORD,
    KAFKA_INPUT_TOPIC,
    KAFKA_OUTPUT_TOPIC,
    MYSQL_SINK_TABLE,
    MAX_OFFSETS_PER_TRIGGER,
)

# ----------------------------------------------------------------------
# I. ІНІЦІАЛІЗАЦІЯ SPARK
# ----------------------------------------------------------------------

JAAS_CONFIG = (
    'org.apache.kafka.common.security.plain.PlainLoginModule required '
    f'username="{KAFKA_USER}" password="{KAFKA_PASSWORD}";'
)

try:
    spark = (
        SparkSession.builder
        .appName("Ivanna-Olympic-Streaming-Pipeline")
        .config("spark.jars", JDBC_DRIVER_PATH)
        # ⚠️ ВАЖЛИВО: підбери версію до твоєї версії Spark
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
        )
        .getOrCreate()
    )
except Exception as e:
    print(f"❌ Помилка ініціалізації Spark: {e}")
    sys.exit(1)

spark.sparkContext.setLogLevel("WARN")

# ----------------------------------------------------------------------
# II. ЕТАП 1–2: ЧИТАННЯ ФІЗИЧНИХ ДАНИХ З MySQL + ОЧИЩЕННЯ
# ----------------------------------------------------------------------

MYSQL_SOURCE_TABLE = "athlete_bio"
SQL_QUERY = f"(SELECT * FROM {MYSQL_SOURCE_TABLE}) AS bio"

try:
    # Етап 1: читаємо сирі біо-дані
    physical_df = (
        spark.read.format("jdbc")
        .options(
            url=JDBC_URL,
            driver=JDBC_DRIVER,
            dbtable=SQL_QUERY,
            user=JDBC_USER,
            password=JDBC_PASSWORD,
        )
        .load()
    )

    # Етап 2: вибір колонок + чистка height/weight
    cleaned_df = (
        physical_df
        .withColumn(
            "height_str",
            regexp_replace(
                trim(col("height").cast("string")),
                ",",
                "."
            )
        )
        .withColumn(
            "weight_str",
            regexp_replace(
                trim(col("weight").cast("string")),
                ",",
                "."
            )
        )
        .filter(col("height_str").isNotNull() & (col("height_str") != ""))
        .filter(col("weight_str").isNotNull() & (col("weight_str") != ""))
        .withColumn("h_cm", col("height_str").cast("double").cast("int"))
        .withColumn("w_kg", col("weight_str").cast("double").cast("int"))
    )

    static_features_df = (
        cleaned_df
        .select(
            col("athlete_id"),
            col("h_cm"),
            col("w_kg"),
            col("sex").alias("gender"),
            col("country_noc").alias("origin_country"),
        )
        # ❗ ВИКИДАЄМО всіх, у кого немає країни або статі
        .filter(col("origin_country").isNotNull())
        .filter(col("gender").isNotNull())
    )

    print("✅ Статичні дані з MySQL (athlete_bio) завантажено та очищено.")

except Exception as e:
    print(f"❌ Помилка завантаження даних з MySQL: {e}")
    spark.stop()
    sys.exit(1)

# ----------------------------------------------------------------------
# III. ЕТАП 3: ЧИТАННЯ ПОТОКОВИХ ДАНИХ З KAFKA
# ----------------------------------------------------------------------

# Схема JSON з топіка результатів
kafka_schema = "athlete_id INT, competition_time LONG, sport STRING, medal STRING"

KAFKA_OPTIONS = {
    "kafka.bootstrap.servers": KAFKA_SERVER,
    "subscribe": KAFKA_INPUT_TOPIC,
    "kafka.security.protocol": "SASL_PLAINTEXT",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": JAAS_CONFIG,
    "startingOffsets": "latest",
    "maxOffsetsPerTrigger": MAX_OFFSETS_PER_TRIGGER,
}

# Етап 3.1: сирий стрім з Kafka
event_stream_df = (
    spark.readStream
    .format("kafka")
    .options(**KAFKA_OPTIONS)
    .load()
)

# Етап 3.2: JSON -> колонки
event_stream_parsed_df = (
    event_stream_df
    .selectExpr("CAST(value AS STRING) AS json_value")
    .withColumn("data", from_json(col("json_value"), kafka_schema))
    .select("data.*")   # athlete_id, competition_time, sport, medal
)

print(f"✅ Потоковий стрім з Kafka ({KAFKA_INPUT_TOPIC}) налаштовано.")

# ----------------------------------------------------------------------
# IV. ЕТАП 4–5: JOIN + АГРЕГАЦІЯ (FEATURE ENGINEERING)
# ----------------------------------------------------------------------

from pyspark.sql.functions import lower, trim, round as F_round

# 4. JOIN з біо-даними (тільки атлети, де є зріст/вага/країна)
enriched_stream_df = event_stream_parsed_df.join(
    static_features_df,
    on="athlete_id",
    how="inner"
)

# 5. Підчищаємо медаль і готуємо агрегати
clean_for_agg_df = (
    enriched_stream_df
    # нормалізуємо medal: nan/None/порожньо → "NoMedal"
    .withColumn(
        "medal_clean",
        when(
            col("medal").isNull()
            | (trim(col("medal")) == "")
            | lower(trim(col("medal").cast("string"))).isin("nan", "none", "na"),
            lit("NoMedal")
        ).otherwise(col("medal"))
    )
)

aggregated_features_df = (
    clean_for_agg_df
    .groupBy(
        col("sport"),
        col("medal_clean"),          # вже без nan
        col("gender"),               # Male/Female з athlete_bio
        col("origin_country"),       # ми вже відфільтрували NULL вище
    )
    .agg(
        F_round(avg("h_cm"), 1).alias("avg_height"),
        F_round(avg("w_kg"), 1).alias("avg_weight"),
    )
    .withColumn("timestamp", current_timestamp())
)

final_features_df = aggregated_features_df.select(
    col("sport"),
    col("medal_clean").alias("medal"),
    col("gender").alias("sex"),
    col("origin_country").alias("country_noc"),
    col("avg_height"),
    col("avg_weight"),
    col("timestamp"),
)



# ----------------------------------------------------------------------
# V. ЕТАП 6: FOREACHBATCH → KAFKA + MYSQL
# ----------------------------------------------------------------------

def write_to_sinks(batch_df, batch_id: int):
    """
    Етап 6: Функція для обробки кожного мікробатчу:
      6.a) запис агрегованих фіч у вихідний Kafka-топік,
      6.b) запис агрегованих фіч у MySQL.
    """
    # У деяких версіях немає batch_df.isEmpty(), тому використовуємо rdd.isEmpty()
    if batch_df.rdd.isEmpty():
        return

    print(f"\n--- Обробка батчу #{batch_id} ---")

    # 6.a) Запис у вихідний Kafka-топік
    try:
        kafka_output_df = (
            batch_df
            .withColumn("key", col("sport").cast("string"))
            .withColumn("value", to_json(struct(col("*"))))
            .select("key", "value")
        )

        (
            kafka_output_df
            .write
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_SERVER)
            .option("topic", KAFKA_OUTPUT_TOPIC)
            .option("kafka.security.protocol", "SASL_PLAINTEXT")
            .option("kafka.sasl.mechanism", "PLAIN")
            .option("kafka.sasl.jaas.config", JAAS_CONFIG)
            .save()
        )

        print(
            f"✅ Батч #{batch_id}: успішно записано "
            f"{batch_df.count()} агрегованих рядків у Kafka ({KAFKA_OUTPUT_TOPIC})."
        )
    except Exception as e:
        print(f"❌ Помилка запису в Kafka для батчу #{batch_id}: {e}")

    # 6.b) Запис у MySQL
    try:
        (
            batch_df
            .write
            .format("jdbc")
            .option("url", JDBC_URL)
            .option("driver", JDBC_DRIVER)
            .option("dbtable", MYSQL_SINK_TABLE)
            .option("user", JDBC_USER)
            .option("password", JDBC_PASSWORD)
            .mode("append")
            .save()
        )

        print(
            f"✅ Батч #{batch_id}: успішно записано "
            f"{batch_df.count()} агрегованих рядків у MySQL ({MYSQL_SINK_TABLE})."
        )
    except Exception as e:
        print(f"❌ Помилка запису в MySQL для батчу #{batch_id}: {e}")

# ----------------------------------------------------------------------
# VI. ЗАПУСК СТРІМУ
# ----------------------------------------------------------------------

query = (
    final_features_df
    .writeStream
    .foreachBatch(write_to_sinks)   # Етап 6: fan-out агрегованих даних
    .outputMode("update")
    .option(
        "checkpointLocation",
        "/tmp/spark_checkpoint/ivanna_olympic_pipeline",
    )
    .start()
)

print("🏁 Стрім запущено. Натисніть Ctrl+C для зупинки.")
query.awaitTermination()
