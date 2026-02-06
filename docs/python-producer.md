# Python Energy Sensor Producer

## Overview

This component is a Python-based Kafka producer that simulates
real-time energy sensor data.

It continuously generates sensor events and publishes them
to the Kafka topic `energy-raw`, serving as the source layer
of the real-time streaming pipeline.

The generated data is later consumed by ksqlDB for alert detection,
enrichment, and window-based aggregation.

---

## Responsibilities

The Python producer is responsible for:

- Simulating multiple energy sensors
- Generating power usage and temperature readings
- Attaching event timestamps
- Publishing JSON-formatted events to Kafka
- Running continuously to emulate real-time data streams

---

## Event Schema

Each produced Kafka message follows this JSON structure:

```json
{
  "sensor_id": "sensor-3",
  "power_usage_kw": 7.5,
  "temperature_c": 62.1,
  "timestamp": "2026-02-06T12:45:32Z"
}
```

### Field Description

- **sensor_id** – unique identifier of the energy sensor
- **power_usage_kw** – simulated power consumption in kilowatts
- **temperature_c** – simulated temperature in Celsius
- **timestamp** – event creation time in ISO-8601 format (UTC)

------

## Kafka Configuration

The producer connects to Kafka using the following configuration:

- **Bootstrap server:** `kafka:29092`
- **Kafka topic:** `energy-raw`
- **Message format:** JSON
- **Acknowledgment mode:** all
- **Retry policy:** enabled

The internal Kafka broker address (`kafka:29092`) is used because
 the producer runs inside a Docker container and communicates
 over the Docker network.

------

## Execution

The producer is built and started using Docker Compose.

### Build the producer image

```
docker-compose build producer
```

### Start the producer container

```
docker-compose up -d producer
```

### Inspect producer logs

```
docker logs -f energy-producer
```

This allows real-time inspection of generated sensor events
 before and after they are sent to Kafka.

------

## Design Considerations

- Python was chosen for clarity and ease of simulation
- Randomized data generation mimics real-world sensor behavior
- JSON format ensures seamless integration with ksqlDB
- Continuous execution models a true streaming data source
- ISO-8601 timestamps enable time-based processing downstream

------

## Implementation – Python Kafka Producer

Below is the full implementation of the Python-based Kafka producer
 used in this project.

```
import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

# -------------------------------------------------------------------
# Kafka Producer Configuration
# -------------------------------------------------------------------
# The producer connects to Kafka using the internal Docker network.
# The broker address "kafka:29092" is reachable from inside containers.
# -------------------------------------------------------------------

producer = KafkaProducer(
    bootstrap_servers="kafka:29092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    retries=5,
    acks="all"
)


TOPIC_NAME = "energy-raw"

# -------------------------------------------------------------------
# Helper function to generate a simulated sensor event
# -------------------------------------------------------------------
def generate_sensor_event():
    """
    Generate a simulated energy sensor event.


    Returns:
        dict: A JSON-serializable dictionary representing
              one sensor measurement.
    """
    return {
        "sensor_id": f"sensor-{random.randint(1, 5)}",
        "power_usage_kw": round(random.uniform(2.0, 12.0), 2),
        "temperature_c": round(random.uniform(30.0, 100.0), 2),
        "timestamp": datetime.utcnow().isoformat()
    }


# -------------------------------------------------------------------
# Main producer loop
# -------------------------------------------------------------------
# This loop continuously generates sensor events and publishes them
# to the Kafka topic. A short sleep simulates a real-time data flow.
# -------------------------------------------------------------------

def main():
    print("Starting energy sensor producer...")


    while True:
        event = generate_sensor_event()


        # Send event to Kafka
        producer.send(TOPIC_NAME, value=event)


        # Ensure the message is delivered
        producer.flush()


        # Log produced event for inspection
        print(f"Produced event: {event}")


        # Simulate sensor reporting interval
        time.sleep(1)

# -------------------------------------------------------------------
# Entry point
# -------------------------------------------------------------------
if __name__ == "__main__":
    main()
```

------

## Role in the Streaming Architecture

This Python producer represents the **source layer**
 of the real-time streaming architecture.

All downstream components—including raw streams, alert streams,
 enriched alerts, and windowed aggregations—depend on the events
 generated by this producer.

It provides a realistic, continuous data flow suitable for
 testing and validating real-time stream processing pipelines.

```

```