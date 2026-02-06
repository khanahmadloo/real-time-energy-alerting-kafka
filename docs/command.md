# Phase 0 – Kafka Infrastructure

docker-compose up -d
docker ps

# Phase 1 – Kafka Topic Creation

docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic energy-raw \
  --partitions 3 \
  --replication-factor 1

docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic energy-clean \
  --partitions 3 \
  --replication-factor 1

docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic energy-alerts \
  --partitions 3 \
  --replication-factor 1

docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --list

# Phase 2 – Energy Sensor Producer

docker-compose build producer

docker-compose up -d producer

docker logs -f energy-producer

# Fix Kafka advertised listeners for Docker networking

docker-compose down
docker-compose up -d

docker logs -f energy-producer

# Fix producer Kafka broker address

docker-compose build producer
docker-compose up -d producer
docker logs -f energy-producer

## Inspect Energy Producer Output

Follow the logs of the energy sensor producer to observe
the generated events before they are sent to Kafka.

```bash
docker logs -f energy-producer
```

This command allows real-time inspection of:

- Generated sensor IDs
- Power usage values
- Temperature readings
- Event timestamps

It is useful for validating producer logic and debugging data generation.

# Verify data in energy-raw topic

docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic energy-raw \
  --from-beginning

At this stage, simulated energy sensor data is continuously produced by a Python Kafka producer
and written into the `energy-raw` topic for downstream stream processing.

## Add ksqlDB service

The ksqlDB service was added to the Docker Compose setup
as a foundation for real-time stream processing.

This phase only ensures that the ksqlDB server is running
and properly connected to Kafka.

## Start ksqlDB server

Start the ksqlDB service using Docker Compose:

```bash
docker-compose up -d ksqldb
```

Verify that the ksqlDB server is running:

```
docker ps | grep ksqldb
```

Connect to the ksqlDB CLI:

```
docker exec -it ksqldb ksql http://ksqldb:8088

```

At this point, the ksqlDB server is running and ready to accept stream and table definitions.



## Phase 3 – Create ksqlDB Stream on energy-raw topic

Connect to the ksqlDB CLI (if not already connected):

```bash
docker exec -it ksqldb ksql http://ksqldb:8088
```

Create a stream on top of the `energy-raw` Kafka topic:

```
CREATE STREAM energy_raw_stream (
  sensor_id VARCHAR,
  power_usage_kw DOUBLE,
  temperature_c DOUBLE,
  timestamp VARCHAR
) WITH (
  KAFKA_TOPIC = 'energy-raw',
  VALUE_FORMAT = 'JSON'
);
```

Verify that the stream was created successfully:

```
SHOW STREAMS;
```

## Phase 3.5 – Query raw energy stream

Query the raw ksqlDB stream to observe incoming sensor events in real time.

```sql
SELECT
  sensor_id,
  power_usage_kw,
  temperature_c,
  timestamp
FROM energy_raw_stream
EMIT CHANGES;
```

This query validates that:

Sensor events are continuously arriving

JSON fields are correctly mapped to the stream schema

Data is ready for downstream alert processing

## Phase 4 – Create and validate alert stream

Create a ksqlDB stream that detects abnormal energy sensor readings
and publishes alert events to a dedicated Kafka topic.

```sql
CREATE STREAM energy_alerts_stream
WITH (
  KAFKA_TOPIC = 'energy-alerts',
  VALUE_FORMAT = 'JSON'
) AS
SELECT
  sensor_id,
  power_usage_kw,
  temperature_c,
  timestamp
FROM energy_raw_stream
WHERE power_usage_kw > 8
   OR temperature_c > 80
EMIT CHANGES;
```

Verify that the alert stream has been created:

```
SHOW STREAMS;
```

Query the alert stream to observe real-time alert events:

```
SELECT
  sensor_id,
  power_usage_kw,
  temperature_c,
  timestamp
FROM energy_alerts_stream
EMIT CHANGES;
```

At this stage, only abnormal sensor events are emitted as alerts
 and written to the `energy-alerts` Kafka topic.

```

```

## Current Project Status – Real-Time Alerting Pipeline

At this stage of the project, the real-time streaming pipeline
has been successfully implemented and validated end-to-end.

### Completed Components

- A Python-based Kafka producer continuously generates simulated
  energy sensor events (power usage and temperature).
- Events are published to the Kafka topic `energy-raw`.
- A ksqlDB stream (`ENERGY_RAW_STREAM`) is created on top of the
  `energy-raw` topic to model raw incoming data.
- The raw stream has been validated using real-time `SELECT` queries
  to ensure correct schema mapping and data integrity.
- A second ksqlDB stream (`ENERGY_ALERTS_STREAM`) has been created
  using business rules to detect abnormal conditions
  (high power usage or high temperature).
- ksqlDB automatically created a new Kafka topic (`energy-alerts`)
  and publishes alert events to it in real time.

### Current Architecture

has been successfully implemented and validated end-to-end.

### Completed Components

- A Python-based Kafka producer continuously generates simulated
  energy sensor events (power usage and temperature).
- Events are published to the Kafka topic `energy-raw`.
- A ksqlDB stream (`ENERGY_RAW_STREAM`) is created on top of the
  `energy-raw` topic to model raw incoming data.
- The raw stream has been validated using real-time `SELECT` queries
  to ensure correct schema mapping and data integrity.
- A second ksqlDB stream (`ENERGY_ALERTS_STREAM`) has been created
  using business rules to detect abnormal conditions
  (high power usage or high temperature).
- ksqlDB automatically created a new Kafka topic (`energy-alerts`)
  and publishes alert events to it in real time.

### Current Architecture

has been successfully implemented and validated end-to-end.

### Completed Components

- A Python-based Kafka producer continuously generates simulated
  energy sensor events (power usage and temperature).
- Events are published to the Kafka topic `energy-raw`.
- A ksqlDB stream (`ENERGY_RAW_STREAM`) is created on top of the
  `energy-raw` topic to model raw incoming data.
- The raw stream has been validated using real-time `SELECT` queries
  to ensure correct schema mapping and data integrity.
- A second ksqlDB stream (`ENERGY_ALERTS_STREAM`) has been created
  using business rules to detect abnormal conditions
  (high power usage or high temperature).
- ksqlDB automatically created a new Kafka topic (`energy-alerts`)
  and publishes alert events to it in real time.

### Current Architecture

has been successfully implemented and validated end-to-end.

### Completed Components

- A Python-based Kafka producer continuously generates simulated
  energy sensor events (power usage and temperature).
- Events are published to the Kafka topic `energy-raw`.
- A ksqlDB stream (`ENERGY_RAW_STREAM`) is created on top of the
  `energy-raw` topic to model raw incoming data.
- The raw stream has been validated using real-time `SELECT` queries
  to ensure correct schema mapping and data integrity.
- A second ksqlDB stream (`ENERGY_ALERTS_STREAM`) has been created
  using business rules to detect abnormal conditions
  (high power usage or high temperature).
- ksqlDB automatically created a new Kafka topic (`energy-alerts`)
  and publishes alert events to it in real time.

### Current Architecture

Python Producer
 ↓
 Kafka Topic: energy-raw
 ↓
 ksqlDB Stream: ENERGY_RAW_STREAM
 ↓ (business rules)
 ksqlDB Stream: ENERGY_ALERTS_STREAM
 ↓
 Kafka Topic: energy-alerts

### Current Phase

The project is currently in the **Real-Time Alert Detection phase**.
Raw sensor data is ingested, processed, and filtered in real time,
and only abnormal events are emitted as alerts for downstream systems.

This foundation enables further extensions such as:
- Window-based alert aggregation
- Alert enrichment with severity levels
- Integration with monitoring or notification systems
- Kafka Streams applications for advanced processing

## Phase 5 – Alert enrichment with business context

In this phase, alert events are enriched with business semantics
to make them more meaningful for downstream systems.

An enriched alert stream is created with additional fields such as:
- alert_type (type of anomaly)
- severity (business impact level)
- alert_time (processing timestamp)

```sql
CREATE STREAM energy_enriched_alerts_stream
WITH (
  KAFKA_TOPIC = 'energy-enriched-alerts',
  VALUE_FORMAT = 'JSON'
) AS
SELECT
  sensor_id,

  CASE
    WHEN power_usage_kw > 8 THEN 'HIGH_POWER'
    WHEN temperature_c > 80 THEN 'HIGH_TEMPERATURE'
  END AS alert_type,

  CASE
    WHEN power_usage_kw > 10 OR temperature_c > 90 THEN 'HIGH'
    WHEN power_usage_kw > 8  OR temperature_c > 80 THEN 'MEDIUM'
    ELSE 'LOW'
  END AS severity,

  power_usage_kw,
  temperature_c,
  timestamp AS event_time,

  ROWTIME AS alert_time
FROM energy_alerts_stream
EMIT CHANGES;
```

Verify the enriched alert stream:

```
SHOW STREAMS;
```

Query enriched alerts in real time:

```
SELECT
  sensor_id,
  alert_type,
  severity,
  power_usage_kw,
  temperature_c,
  event_time,
  alert_time
FROM energy_enriched_alerts_stream
EMIT CHANGES;
```

At this stage, alert events contain meaningful business context
 and are ready for consumption by monitoring or notification systems.

```

```

## Phase 4 – Stream Inspection & Windowed Aggregation (ksqlDB)

### 1. Verify raw stream data (live inspection)
This command reads incoming events from the raw Kafka topic via ksqlDB.
It helps us understand what data the producer is generating in real time.

```sql
SELECT
  sensor_id,
  power_usage_kw,
  temperature_c,
  timestamp
FROM energy_raw_stream
EMIT CHANGES;
```

Explanation:

- This is a **live SELECT** (push query)
- It does NOT create a new topic
- Used only for inspection and debugging
- Press CTRL+C to stop

### 2. Create windowed aggregation table (1-minute tumbling window)

We aggregate sensor data per sensor_id over non-overlapping 1-minute windows.

```
CREATE TABLE energy_window_alerts
WITH (
  KAFKA_TOPIC = 'energy-window-alerts',
  VALUE_FORMAT = 'JSON'
) AS
SELECT
  sensor_id,
  WINDOWSTART AS window_start,
  WINDOWEND   AS window_end,
  AVG(power_usage_kw) AS avg_power_usage,
  AVG(temperature_c)  AS avg_temperature
FROM energy_raw_stream
WINDOW TUMBLING (SIZE 1 MINUTE)
GROUP BY sensor_id
EMIT CHANGES;
```

Explanation:

- This creates a **TABLE**, not a STREAM
- Uses **TUMBLING WINDOW** (no overlap between windows)
- Each event belongs to exactly one 1-minute window
- A **new Kafka topic** is created: `energy-window-alerts`
- This table is continuously updated

------

### 3. Verify created tables

Check that the windowed aggregation table exists.

```
SHOW TABLES;
```

Explanation:

- Lists all ksqlDB tables
- Confirms that `ENERGY_WINDOW_ALERTS` is registered

------

### 4. Read windowed aggregation results (live)

Inspect the aggregated results per window.

```
SELECT
  sensor_id,
  window_start,
  window_end,
  avg_power_usage,
  avg_temperature
FROM energy_window_alerts
EMIT CHANGES;
```

Explanation:

- Live view of aggregated metrics
- Each row represents **one sensor in one 1-minute window**
- Windows are **non-overlapping**
- Press CTRL+C to stop

------

### 5. (Optional) Verify underlying Kafka topic directly

Consume the windowed results from Kafka to confirm topic creation.

```
docker exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic energy-window-alerts \
  --from-beginning
```

Explanation:

- Confirms ksqlDB actually materialized results into Kafka
- Useful for debugging or downstream consumers

------

## Project Completion and Environment Shutdown

At this point, the real-time streaming pipeline has been fully implemented
and validated. All core components have been tested successfully.

### Docker Environment Management

All services in this project are orchestrated using Docker Compose,
including Kafka, Zookeeper, ksqlDB, and the Python producer.

To stop all running containers gracefully, use the following command:

```bash
docker-compose down
```

This command:

- Stops all running containers
- Removes containers and networks created by Docker Compose
- Preserves images and volumes unless explicitly removed

It is recommended to shut down the environment once testing
 and validation are complete.

------

## Final Project Summary

This project demonstrates an end-to-end real-time streaming pipeline using
 Apache Kafka and ksqlDB, including:

- Real-time data generation using a Python Kafka producer
- Stream ingestion from Kafka topics into ksqlDB
- Live stream inspection using push queries
- Window-based aggregation using tumbling windows
- Time-based analysis using epoch timestamps
- Real-time monitoring of aggregated energy sensor metrics

The system models a realistic industrial streaming use case
 for energy monitoring and real-time analytics.

This project can be extended in the future with alerting logic,
 severity levels, external sinks, or visualization layers,
 but in its current form it already represents a complete
 and production-like streaming data pipeline.

```

```