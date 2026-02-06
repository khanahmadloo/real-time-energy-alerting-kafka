# System Architecture – Real-Time Energy Streaming & Alerting

This diagram illustrates the complete end-to-end architecture
of the real-time energy monitoring and alerting system.

The data flow is shown from top to bottom.

```
+----------------------------------+
|  Python Energy Producer           |
|  (Simulated Sensors)              |
+----------------------------------+
               |
               v
+----------------------------------+
|  Kafka Topic                      |
|  energy-raw                       |
+----------------------------------+
               |
               v
+----------------------------------+
|  ksqlDB Stream                    |
|  ENERGY_RAW_STREAM                |
+----------------------------------+
               |
               v
+----------------------------------+
|  ksqlDB Stream                    |
|  ENERGY_ALERTS_STREAM             |
|  (Threshold-based filtering)      |
+----------------------------------+
               |
               v
+----------------------------------+
|  Kafka Topic                      |
|  energy-alerts                    |
+----------------------------------+
               |
               v
+----------------------------------+
|  ksqlDB Stream                    |
|  ENERGY_ENRICHED_ALERTS_STREAM    |
|  (Alert enrichment & severity)    |
+----------------------------------+
               |
               v
+----------------------------------+
|  Kafka Topic                      |
|  energy-enriched-alerts           |
+----------------------------------+
               |
               v
+----------------------------------+
|  ksqlDB Table                     |
|  ENERGY_WINDOW_ALERTS             |
|  (1-minute tumbling window)       |
+----------------------------------+
               |
               v
+----------------------------------+
|  Kafka Topic                      |
|  energy-window-alerts             |
+----------------------------------+
```

------

## Architecture Explanation

- **Python Energy Producer**
   Simulates energy sensor readings and continuously publishes events.
- **Kafka Topic – `energy-raw`**
   Stores raw, immutable sensor events.
- **`ENERGY_RAW_STREAM`**
   Represents raw Kafka events as a structured ksqlDB stream.
- **`ENERGY_ALERTS_STREAM`**
   Filters abnormal readings based on predefined thresholds.
- **Kafka Topic – `energy-alerts`**
   Contains raw alert events.
- **`ENERGY_ENRICHED_ALERTS_STREAM`**
   Adds business context such as alert type, severity, and alert time.
- **Kafka Topic – `energy-enriched-alerts`**
   Stores enriched, production-ready alert events.
- **`ENERGY_WINDOW_ALERTS` (TABLE)**
   Performs stateful aggregation using non-overlapping 1-minute tumbling windows.
- **Kafka Topic – `energy-window-alerts`**
   Contains aggregated, window-based alert metrics.

------

## Key Characteristics

- Top-to-bottom data flow
- Clear separation of concerns
- Combination of stateless and stateful stream processing
- Fully containerized using Docker Compose
- Production-style Kafka + ksqlDB architecture

```

```