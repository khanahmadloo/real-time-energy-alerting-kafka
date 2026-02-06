# This script simulates energy sensor data
# and continuously publishes events to a Kafka topic.
#
# The goal is to generate realistic streaming data
# that can be consumed by ksqlDB and Kafka Streams.

import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer



# Kafka broker address
# Connect to the Kafka broker listening on port 29092 inside the Docker network.
KAFKA_BROKER = "kafka:29092"

# Kafka topic for raw energy sensor data
TOPIC_NAME = "energy-raw"


def create_producer():
    """
    Create and return a Kafka producer instance.
    The producer serializes Python dictionaries into JSON bytes.
    """
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )


def generate_sensor_event():
    """
    Generate a single energy sensor event.
    Values are randomized to simulate real sensor behavior.
    """
    return {
        "sensor_id": f"sensor-{random.randint(1, 5)}",
        "power_usage_kw": round(random.uniform(0.5, 10.0), 2),
        "temperature_c": round(random.uniform(15.0, 90.0), 2),
        "timestamp": datetime.utcnow().isoformat()
    }


def main():
    """
    Main loop that continuously sends sensor events to Kafka.
    """
    producer = create_producer()

    while True:
        event = generate_sensor_event()

        # Send event to Kafka topic
        producer.send(TOPIC_NAME, value=event)

        # Print the event for debugging and visibility
        print(f"Sent event: {event}")

        # Simulate real-time data with a delay
        time.sleep(1)


if __name__ == "__main__":
    main()