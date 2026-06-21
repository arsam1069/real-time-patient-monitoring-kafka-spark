import json
import os
import random
import time
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka-service:9092")
TOPIC_NAME = os.getenv("TOPIC_NAME", "patient-health")
SEND_INTERVAL_SECONDS = float(os.getenv("SEND_INTERVAL_SECONDS", "2"))


def create_kafka_producer() -> KafkaProducer:
    """Create Kafka producer with retry because Kafka may start slowly inside Kubernetes."""
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            )
            print(f"Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}", flush=True)
            return producer
        except NoBrokersAvailable:
            print("Kafka is not ready yet. Retrying in 5 seconds...", flush=True)
            time.sleep(5)


def generate_patient_reading() -> dict:
    """Generate simulated patient vital signs."""
    return {
        "patient_id": random.randint(100, 105),
        "heart_rate": random.randint(45, 130),
        "systolic_bp": random.randint(90, 190),
        "diastolic_bp": random.randint(55, 125),
        "oxygen_saturation": random.randint(88, 100),
        "temperature_c": round(random.uniform(35.5, 39.5), 1),
        "timestamp": int(time.time()),
    }


def main() -> None:
    producer = create_kafka_producer()
    print("Patient data generator started...", flush=True)

    while True:
        data = generate_patient_reading()
        producer.send(TOPIC_NAME, data)
        producer.flush()
        print(f"Sent data: {data}", flush=True)
        time.sleep(SEND_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
