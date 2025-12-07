"""
Створення Kafka-топіків для стримінгового пайплайну:
 - <prefix>athlete_results_in
 - <prefix>ml_model_features_out
"""

import sys
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import NoBrokersAvailable, TopicAlreadyExistsError
from configs import (
    KAFKA_SERVER,
    KAFKA_USER,
    KAFKA_PASSWORD,
    UNIQUE_PREFIX,
    KAFKA_INPUT_TOPIC,
    KAFKA_OUTPUT_TOPIC,
)

# --- УНІКАЛЬНІ НАЗВИ ТОПІКІВ ---
IN_TOPIC = KAFKA_INPUT_TOPIC
OUT_TOPIC = KAFKA_OUTPUT_TOPIC

# Параметри створення топіка
PARTITIONS = 3
REPLICATION_FACTOR = 1
CLIENT_ID = f"admin_{UNIQUE_PREFIX}client"

TOPICS_TO_CREATE = [
    NewTopic(name=IN_TOPIC, num_partitions=PARTITIONS, replication_factor=REPLICATION_FACTOR),
    NewTopic(name=OUT_TOPIC, num_partitions=PARTITIONS, replication_factor=REPLICATION_FACTOR),
]

# JAAS-конфіг для SASL_PLAINTEXT
JAAS_CONFIG = (
    'org.apache.kafka.common.security.plain.PlainLoginModule required '
    f'username="{KAFKA_USER}" password="{KAFKA_PASSWORD}";'
)


def create_kafka_topics():
    """Створює нові Kafka-топіки."""
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=[KAFKA_SERVER],
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="PLAIN",
            sasl_plain_username=KAFKA_USER,
            sasl_plain_password=KAFKA_PASSWORD,
            client_id=CLIENT_ID,
            request_timeout_ms=15000,
        )
    except NoBrokersAvailable:
        print(f"❌ Брокер Kafka недоступний за адресою {KAFKA_SERVER}")
        sys.exit(1)
    except Exception as e:
        print(f"❌ Помилка підключення до Kafka: {e}")
        sys.exit(1)

    print(f"✅ Підключення до Kafka успішне. Створюємо топіки...")

    try:
        admin.create_topics(new_topics=TOPICS_TO_CREATE, validate_only=False)
        print("=" * 40)
        print(f"🎉 Успішно створено топіки:\n → {IN_TOPIC}\n → {OUT_TOPIC}")
        print("=" * 40)
    except TopicAlreadyExistsError:
        print(f"⚠️ Топіки вже існують. Продовжуємо.")
    except Exception as e:
        print(f"❌ Помилка при створенні топіків: {e}")
    finally:
        admin.close()


if __name__ == "__main__":
    create_kafka_topics()
