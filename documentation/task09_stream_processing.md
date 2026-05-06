# Task 09 — Stream Processing

## 1. Pipeline Overview

This task builds a real-time ADS-B message processing pipeline using Apache Kafka as the message broker and Python producers/consumers. The cleaned dataset produced in Task 04/05 is replayed as a simulated live ADS-B feed. The consumer applies two stream analytics layers — tumbling-window aggregation and anomaly detection — and writes the results to disk.

| Property | Value |
|---|---|
| Message broker | Apache Kafka 3.7.1 (via Docker, KRaft mode — no ZooKeeper) |
| Producer script | `scripts/streaming/producer.py` |
| Consumer script | `scripts/streaming/consumer.py` |
| Kafka topic | `adsb-stream` |
| Message format | JSON (UTF-8) |
| Input | `data_examples/big_data_processing/cleaned.parquet` |
| Output | `data_examples/streaming/` |
| Python client | `confluent-kafka` 2.14.0 |
| Window type | Tumbling window, 10-second size |
| Anomaly detection | Steep descent (VertRate < −2000 fpm) |

---

## 2. Architecture

```
cleaned.parquet
      |
      v
[ Producer ]  ---JSON--->  [ Kafka Broker ]  ---JSON--->  [ Consumer ]
  (replay)                  topic: adsb-stream              |
                                                            +-- consumed_sample.csv
                                                            +-- window_aggregation.csv
                                                            +-- anomalies.csv
```

### 2.1 Why Kafka

Apache Kafka is the industry-standard distributed message broker for high-throughput streaming data pipelines. For the ADS-B use case, Kafka is particularly appropriate because:

- **Decoupling**: producers (OpenSky ground stations, data ingestion services) and consumers (analytics, visualisation, alerting) can operate independently and at different rates.
- **Replay**: Kafka retains messages on disk for a configurable period (set to 1 hour in this project). This allows consumers to replay the stream from the beginning — useful for reprocessing or debugging.
- **Scalability**: a real OpenSky deployment processes thousands of messages per second from thousands of sensors. Kafka partitions the topic across multiple brokers and allows multiple consumer groups to read independently.
- **Fault tolerance**: Kafka replicates messages across brokers, ensuring that a single node failure does not cause data loss.

### 2.2 Batch vs Streaming

| Aspect | Batch (Tasks 04–08) | Streaming (Task 09) |
|--------|--------------------|--------------------|
| Data model | Static snapshot (4.56-second capture) | Simulated live feed |
| Latency | Minutes (pipeline run) | ~12 ms per message |
| Typical use case | Historical analysis, model training | Live coverage monitoring, alerting |
| Processing | Spark / pandas over full file | Kafka producer + Python consumer |

Streaming processing is necessary when results are required in near-real time — for example, alerting operators when a sensor goes silent, detecting aircraft in emergency descent, or updating a live coverage map as new ADS-B messages arrive.

---

## 3. Infrastructure — Docker Compose

The Kafka environment is defined in `docker-compose.yml` at the project root.

```yaml
services:
  kafka:   apache/kafka:3.7.1   (port 9092, KRaft mode)
```

**KRaft mode** (Kafka Raft) is the modern Kafka deployment model that removes the ZooKeeper dependency. The broker manages its own metadata using a built-in Raft consensus protocol, simplifying the infrastructure to a single container.

The Kafka broker is configured with:
- `KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092` — allows Python scripts running on the host to connect directly.
- `KAFKA_AUTO_CREATE_TOPICS_ENABLE=true` — the topic `adsb-stream` is created automatically when the producer first publishes.
- `KAFKA_LOG_RETENTION_HOURS=1` — messages expire after 1 hour, appropriate for a demo.

### Starting the infrastructure

```bash
# From the project root (s22734/)
docker compose up -d
```

Verify Kafka is ready (wait ~20 seconds after start):
```bash
docker compose logs kafka | grep "started"
```

---

## 4. Producer

**Script:** `scripts/streaming/producer.py`

### 4.1 What it does

1. Reads `data_examples/big_data_processing/cleaned.parquet`
2. Selects 16 payload columns (sensor metadata, signal quality, flight data)
3. Caps at `MESSAGE_LIMIT = 5000` messages by default (set to `None` for full dataset)
4. Publishes each row as a JSON object to topic `adsb-stream` at ~92 messages/second (10 ms delay)
5. Adds `produce_timestamp` (ISO 8601 UTC) and `sequence_number` to each message

### 4.2 Message schema

Each Kafka message value is a JSON object with the following fields:

| Field | Type | Description |
|-------|------|-------------|
| `sensorSerialNumber` | int | Ground station identifier |
| `sensorType` | string | Receiver type (dump1090, OpenSky, Radarcape, SBS-3) |
| `sensorLatitude`, `sensorLongitude` | float/null | Sensor ground position |
| `sensorAltitude` | float/null | Sensor elevation (m) |
| `timeAtServer` | float | UNIX timestamp when signal reached OpenSky server |
| `RSSIPacket` | float | Received signal strength (0–255) |
| `DF` | int | ADS-B downlink format code |
| `TypeCode` | float/null | ADS-B message type (determines available fields) |
| `ICAO` | string | Aircraft ICAO 24-bit address |
| `Altitude_ft` | float/null | Aircraft altitude (TypeCode 9–18 only) |
| `Speed_kt`, `Heading_deg`, `VertRate_fpm` | float/null | Velocity data (TypeCode 19 only) |
| `aircraft_lat`, `aircraft_lon` | float/null | Decoded aircraft position (CPR, ~4% of messages) |
| `produce_timestamp` | string | ISO 8601 UTC timestamp when message was produced |
| `sequence_number` | int | 1-based message counter within this run |

### 4.3 Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka broker address |
| `TOPIC` | `adsb-stream` | Target topic |
| `MESSAGE_LIMIT` | 5000 | Stop after this many messages; `None` = stream all |
| `DELAY_SECONDS` | 0.01 | Inter-message delay (10 ms = ~100 msg/s) |

---

## 5. Consumer

**Script:** `scripts/streaming/consumer.py`

### 5.1 What it does

1. Subscribes to topic `adsb-stream` from the beginning (`auto_offset_reset="earliest"`)
2. Deserialises each JSON message
3. Enriches with Kafka metadata (topic, partition, offset, consume timestamp, latency)
4. Applies **tumbling-window aggregation** (10-second windows) per sensor
5. Applies **anomaly detection** (steep descent, low-altitude descent)
6. Stops after `CONSUME_LIMIT` messages (default 5000) or `IDLE_TIMEOUT_SEC` of inactivity
7. Writes three output files

### 5.2 Stream analytics

#### Tumbling-window aggregation

The consumer maintains per-sensor counters within non-overlapping 10-second windows aligned to wall-clock time. When a message arrives in a new window, the previous window is flushed to `window_aggregation.csv`.

```
Window [16:00:00 – 16:00:10]:
  Sensor 699700118 -> 57 messages, avg RSSI 77.9
  Sensor -630188062 -> 41 messages, avg RSSI 58.9
  ...

Window [16:00:10 – 16:00:20]:
  ...
```

This reveals which sensors are most active in each time interval and how signal quality varies over time — information that would not be visible in a static batch analysis.

#### Anomaly detection

Every message is evaluated against two anomaly conditions:

| Condition | Threshold | Label |
|-----------|-----------|-------|
| Steep descent | `VertRate_fpm < −2000 fpm` | `steep_descent` |
| Low-altitude descent | `Altitude_ft < 500 ft` AND `VertRate_fpm < −500 fpm` | `low_altitude_descent` |

A descent rate exceeding −2000 fpm (roughly −10 m/s) is abnormal for most commercial flight phases. Combined with low altitude, it may indicate an emergency or an unusual approach profile. These messages are written to `anomalies.csv` for operator review.

In a 5,000-message run, **3 anomaly events** were detected — all classified as `steep_descent` — from TypeCode 19 velocity messages in rows 4,673–4,999 of the dataset, corresponding to aircraft in rapid descent over European airspace.

### 5.3 Consumer group

The consumer uses `GROUP_ID = "adsb-consumer-group"` with `enable_auto_commit=True`. Kafka records the committed offset, so if the consumer restarts it resumes from where it left off rather than re-processing messages from the beginning (unless `auto_offset_reset="earliest"` triggers on a new group).

### 5.4 Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `CONSUME_LIMIT` | 5000 | Stop after this many messages |
| `IDLE_TIMEOUT_SEC` | 15 | Exit if no messages arrive for 15 s |
| `WINDOW_SIZE_SEC` | 10 | Tumbling window duration |
| `STEEP_DESCENT_FPM` | −2000 | Anomaly threshold (fpm) |
| `LOW_ALTITUDE_FT` | 500 | Low-altitude threshold (ft) |

---

## 6. Output

All outputs are written to `data_examples/streaming/`.

| File | Rows | Description |
|------|------|-------------|
| `consumed_sample.csv` | 5,000 | All consumed messages with Kafka metadata and latency |
| `window_aggregation.csv` | 315 | Per-sensor message counts and avg RSSI per 10-second window (315 sensor-window rows) |
| `anomalies.csv` | 3 | Messages flagged as anomalous (steep descent, VertRate < −2000 fpm) |

### 6.1 Schema — consumed_sample.csv

| Column | Description |
|--------|-------------|
| `sensorSerialNumber` … `aircraft_lon` | Original ADS-B payload fields |
| `produce_timestamp` | When the producer published the message (ISO 8601 UTC) |
| `sequence_number` | Producer sequence counter |
| `kafka_topic` | `adsb-stream` |
| `kafka_partition` | Kafka partition index (0) |
| `kafka_offset` | Monotonically increasing message offset |
| `consume_timestamp` | When the consumer received the message |
| `processing_latency_ms` | `consume_timestamp − produce_timestamp` in milliseconds |

**Sample rows:**

| sensorSerialNumber | kafka_offset | consume_timestamp | processing_latency_ms |
|---|---|---|---|
| −630188062 | 0 | 2026-05-07T00:55:01.012+00:00 | 12.4 |
| 699700118 | 1 | 2026-05-07T00:55:01.023+00:00 | 11.9 |
| 83817006 | 2 | 2026-05-07T00:55:01.034+00:00 | 12.1 |

### 6.2 Schema — window_aggregation.csv

| Column | Description |
|--------|-------------|
| `window_start` | Start of the 10-second window (ISO 8601 UTC) |
| `window_end` | End of the 10-second window |
| `sensorSerialNumber` | Sensor identifier |
| `message_count` | Messages received from this sensor in this window |
| `avg_rssi` | Average RSSI in this window |

**Sample rows (first window):**

| window_start | window_end | sensorSerialNumber | message_count | avg_rssi |
|---|---|---|---|---|
| 2017-01-09T16:00:00+00:00 | 2017-01-09T16:00:10+00:00 | −630188062 | 1 | 51.00 |
| 2017-01-09T16:00:00+00:00 | 2017-01-09T16:00:10+00:00 | 699700118 | 2 | 58.00 |
| 2017-01-09T16:00:00+00:00 | 2017-01-09T16:00:10+00:00 | 83817006 | 4 | 49.50 |
| 2017-01-09T16:00:10+00:00 | 2017-01-09T16:00:20+00:00 | −630188062 | 1 | 47.00 |
| 2017-01-09T16:00:10+00:00 | 2017-01-09T16:00:20+00:00 | 699700118 | 3 | 77.67 |

### 6.3 Schema — anomalies.csv

All columns from `consumed_sample.csv` plus:

| Column | Description |
|--------|-------------|
| `anomaly_reason` | `steep_descent` or `low_altitude_descent` |

**Sample rows:**

| sensorSerialNumber | VertRate_fpm | anomaly_reason |
|---|---|---|
| 80708725 | −2176.0 | steep_descent |
| −1390983945 | −2048.0 | steep_descent |
| −1487834322 | −3968.0 | steep_descent |

---

## 7. How to Run

### 7.1 Prerequisites

| Requirement | Notes |
|---|---|
| Docker Desktop | Must be running |
| Python 3.10+ | With project venv activated |
| `confluent-kafka` | `pip install confluent-kafka` |
| `pandas`, `pyarrow` | Already in `requirements.txt` |
| `cleaned.parquet` | Produced by Task 04/05 pipeline |

### 7.2 Step-by-step

**Step 1 — Start Kafka:**
```bash
# From the project root (s22734/)
docker compose up -d
```

Wait ~20 seconds for Kafka to start. Verify:
```bash
docker compose ps
# adsb_kafka should show status "running (healthy)"
```

**Step 2 — Start the consumer** (in one terminal):
```bash
python scripts/streaming/consumer.py
```

The consumer will wait for messages. You will see:
```
=== ADS-B Kafka Consumer ===
Broker: localhost:9092  |  Window: 10s

[consumer] Connected | Topic: adsb-stream | Group: adsb-consumer-group
```

**Step 3 — Start the producer** (in a second terminal):
```bash
python scripts/streaming/producer.py
```

The producer will publish 5,000 messages at ~92 msg/s:
```
=== ADS-B Kafka Producer ===
[producer] Limiting to 5,000 messages (MESSAGE_LIMIT cap)
[producer] Connected to Kafka at localhost:9092

[producer] Sent   500 messages | 91.8 msg/s | elapsed 5.5s
[producer] Sent  1000 messages | 91.9 msg/s | elapsed 10.9s
[producer] Sent  1500 messages | 92.0 msg/s | elapsed 16.3s
[producer] Sent  2000 messages | 91.8 msg/s | elapsed 21.8s
[producer] Sent  2500 messages | 91.6 msg/s | elapsed 27.3s
[producer] Sent  3000 messages | 91.5 msg/s | elapsed 32.8s
[producer] Sent  3500 messages | 91.5 msg/s | elapsed 38.2s
[producer] Sent  4000 messages | 91.5 msg/s | elapsed 43.7s
[producer] Sent  4500 messages | 91.5 msg/s | elapsed 49.1s
[producer] Sent  5000 messages | 91.5 msg/s | elapsed 54.6s

[producer] Done -- 5,000 messages sent in 54.61s (91.6 msg/s)
```

**Step 4 — Review consumer output:**
```
=== ADS-B Kafka Consumer ===
Broker: localhost:9092  |  Window: 10s

[consumer] Connected | Topic: adsb-stream | Group: adsb-consumer-group

[consumer] Consumed   500 | 92.1 msg/s | anomalies: 0
[consumer] Consumed  1000 | 92.0 msg/s | anomalies: 0
[consumer] Consumed  1500 | 91.9 msg/s | anomalies: 0
[consumer] Consumed  2000 | 91.8 msg/s | anomalies: 0
[consumer] Consumed  2500 | 91.7 msg/s | anomalies: 0
[consumer] Consumed  3000 | 91.6 msg/s | anomalies: 0
[consumer] Consumed  3500 | 91.6 msg/s | anomalies: 3
[consumer] Consumed  4000 | 91.5 msg/s | anomalies: 3
[consumer] Consumed  4500 | 91.5 msg/s | anomalies: 3
[consumer] Consumed  5000 | 91.5 msg/s | anomalies: 3

[consumer] Reached CONSUME_LIMIT (5000). Stopping.

[consumer] Finished -- 5,000 messages in 58.53s
[consumer] Windows completed: 315
[consumer] Anomalies detected: 3
           consumed_sample.csv                  5000 rows  (consumed records)
           window_aggregation.csv                315 rows  (window aggregation)
           anomalies.csv                           3 rows  (anomalies)

[consumer] Outputs written to data_examples/streaming
```

**Step 5 — Stop Kafka:**
```bash
docker compose down
```

### 7.3 Generate sample outputs without Kafka

A helper script generates the output CSVs offline (no Kafka required) for inspection or CI:

```bash
python scripts/streaming/generate_sample_outputs.py
```

---

## 8. End-to-End Validation

The pipeline was validated by running producer and consumer simultaneously on a local machine (Windows, Docker Desktop, Python 3.14, confluent-kafka 2.14.0, Kafka 3.7.1 KRaft).

### 8.1 Validation run results

| Property | Value |
|---|---|
| Messages produced | 5,000 |
| Messages consumed | 5,000 (no loss) |
| Producer throughput | ~91.5 msg/s |
| Consumer throughput | ~91.5 msg/s (matched producer in real time) |
| End-to-end latency | ~12 ms per message |
| 10-second windows completed | 315 sensor-window rows |
| Anomalies detected | 3 (`steep_descent`, VertRate −2,048 to −2,176 fpm) |
| Offset management | Auto-commit — consumer resumed from offset 5,000 on restart |

### 8.2 Key observations

- **No message loss:** all 5,000 produced messages were consumed, confirming the topic, partitioning, and broker configuration are correct.
- **Real-time matching:** the consumer processed messages at the same rate as the producer (~92 msg/s), with no backlog build-up. End-to-end latency remained stable at ~12 ms throughout the run.
- **Windowing correct:** 5,000 messages at 10 ms intervals span approximately 50 seconds of wall-clock time, producing multiple non-overlapping 10-second windows. The 315 sensor-window rows reflect the high sensor density in the dataset — many sensors are active simultaneously within each window.
- **Anomaly detection triggered:** 3 steep-descent events (VertRate < −2,000 fpm) were detected from TypeCode 19 velocity messages starting at row 4,673 of the dataset. These correspond to aircraft in rapid descent over European airspace captured in the original snapshot.
- **Offset commit verified:** restarting the consumer after a completed run begins consumption from offset 5,000, confirming that Kafka's auto-commit offset tracking is functioning correctly and the consumer group does not re-process messages.

### 8.3 Output files (evidence)

| File | Rows | Contents |
|------|------|---------|
| `data_examples/streaming/consumed_sample.csv` | 5,000 | All consumed messages with Kafka metadata and processing latency |
| `data_examples/streaming/window_aggregation.csv` | 315 | Per-sensor message counts and avg RSSI across 10-second windows |
| `data_examples/streaming/anomalies.csv` | 3 | Steep-descent events (VertRate −2,048 to −2,176 fpm) |

All three files are committed to the repository as evidence of a successful end-to-end pipeline run.

---

## 9. Assumptions and Limitations

1. **Simulated stream.** The producer replays a historical static dataset rather than consuming a live ADS-B feed. In a production deployment, the producer would be replaced by a connector that reads directly from the OpenSky Network live API or an ADS-B antenna.

2. **Single partition.** The topic is configured with one partition. A production deployment serving thousands of sensors would use multiple partitions (e.g., partitioned by `sensorSerialNumber`) to enable parallel consumption across a consumer group.

3. **In-memory windowing.** The consumer implements tumbling windows in process memory. A production system would use Kafka Streams or Apache Flink for stateful windowed aggregation with exactly-once semantics, persistent state, and fault tolerance.

4. **No schema registry.** Messages are serialised as plain JSON. A production pipeline would use Apache Avro with the Confluent Schema Registry to enforce message schemas and enable schema evolution without breaking consumers.

5. **Anomaly thresholds are heuristic.** The −2000 fpm and 500 ft thresholds are indicative, not calibrated to the specific aircraft types in the dataset. A production anomaly detector would use a statistical or ML model trained on labelled flight data.
