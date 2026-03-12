# Flink Anomaly Detection Application

A real-time anomaly detection application built with Apache Flink that monitors network traffic on Amazon Kinesis Data Streams (KDS) and identifies potential fragmentation-based attack patterns.

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Detection Logic](#detection-logic)
- [Prerequisites](#prerequisites)
- [Project Structure](#project-structure)
- [Building the Application](#building-the-application)
- [Configuration](#configuration)
- [Running the Application](#running-the-application)
- [Sample Events](#sample-events)
- [Testing](#testing)

## Overview

This application reads network events from an Amazon Kinesis Data Stream, analyzes traffic patterns per destination IP address, detects fragmentation-based attacks in real time, and publishes attack analysis results to a target Kinesis Data Stream.

Key technologies:

- **Java 21**
- **Apache Flink 1.20** (DataStream API)
- **Amazon Kinesis Data Streams** (source and sink via `flink-connector-aws-kinesis-streams 5.1.0-1.20`)
- **Jackson** for JSON serialization/deserialization
- **JUnit 5** with Flink test utilities for testing

## Architecture

The application follows a streaming pipeline architecture:

```
KDS Source Stream
       |
       v
  Deserialize JSON --> NetworkEvent
       |
       v
  keyBy(destination IP)
       |
       v
  AnomalyDetector (KeyedProcessFunction)
       |
       v
  Serialize JSON <-- AttackAnalysis
       |
       v
KDS Target Stream
```

**Data flow:**

1. Network events are consumed from a Kinesis source stream.
2. Events are deserialized from JSON into `NetworkEvent` POJOs.
3. Events are partitioned by destination IP address (`ip_dst`).
4. The `AnomalyDetector` operator maintains per-key state and applies pattern detection logic.
5. When an attack pattern is detected, an `AttackAnalysis` result is produced.
6. Results are serialized to JSON and written to a Kinesis target stream.

The application uses **event time processing** with bounded-out-of-orderness watermarks (5 seconds) and idle source detection (30 seconds). Checkpointing is enabled at 60-second intervals.

## Detection Logic

The `AnomalyDetector` identifies fragmentation-based network attacks using the following pattern:

1. **Accumulate low-packet events** -- consecutive events with fewer than 10 packets are collected per destination IP.
2. **Trigger on high-packet event** -- when an event with 10 or more packets arrives, the accumulated low-packet events are evaluated.
3. **Pattern match** -- an attack is detected if:
   - There are between 10 and 30 accumulated low-packet events (fragment count).
   - All events (including the trigger) occurred within a 1-minute time window.
4. **State cleanup** -- if no high-packet event arrives within 1 minute, event-time timers automatically clear stale state.

When an attack is detected, the analysis output includes:

| Field | Description |
|-------|-------------|
| `attacker_ip` | Most frequent source IP among the fragment events |
| `target_ip` | Destination IP address under attack |
| `attack_start_time` | Timestamp of the earliest fragment event |
| `attack_end_time` | Timestamp of the trigger event |
| `attack_duration_ms` | Duration from first fragment to trigger event |
| `fragment_count` | Number of low-packet fragment events |
| `avg_fragment_size` | Average byte size across fragment events |
| `size_reduction_percentage` | Percentage reduction compared to the trigger event size |
| `summary` | Human-readable description of the detected attack |

## Prerequisites

- **Java 21** (JDK)
- **Apache Maven 3.9+**
- **AWS Account** with:
  - A Kinesis Data Stream for the source (network events)
  - A Kinesis Data Stream for the target (attack analysis output)
  - IAM credentials configured with permissions to read from and write to the streams
- **Apache Flink 1.20 cluster** (for deployment) -- for example, [Amazon Managed Service for Apache Flink](https://aws.amazon.com/managed-service-apache-flink/)

## Project Structure

```
.
├── pom.xml                                           # Maven build configuration
├── src/
│   ├── main/
│   │   ├── java/com/amazonaws/services/msf/
│   │   │   ├── StreamingJob.java                     # Main entry point
│   │   │   ├── model/
│   │   │   │   ├── NetworkEvent.java                 # Input event POJO
│   │   │   │   └── AttackAnalysis.java               # Output analysis POJO
│   │   │   ├── operator/
│   │   │   │   └── AnomalyDetector.java              # Core detection logic
│   │   │   └── serde/
│   │   │       ├── NetworkEventDeserializationSchema.java
│   │   │       └── AttackAnalysisSerializationSchema.java
│   │   └── resources/
│   │       └── log4j2.properties                     # Logging configuration
│   └── test/
│       └── java/com/amazonaws/services/msf/
│           ├── StreamingJobIntegrationTest.java       # Integration tests (3 tests)
│           ├── operator/
│           │   └── AnomalyDetectorTest.java           # Unit tests (6 tests)
│           └── serde/
│               └── SerializationTest.java             # Serialization tests (5 tests)
└── README.md
```

## Building the Application

Build the shaded fat JAR:

```bash
mvn clean package
```

This produces a self-contained JAR at `target/flink-anomaly-detection-1.0.0.jar` (~43 MB) that includes all required dependencies except the Flink runtime (which is provided by the cluster).

To build without running tests:

```bash
mvn clean package -DskipTests
```

## Configuration

The application accepts configuration through command-line arguments or environment variables. Command-line arguments take precedence over environment variables.

| Parameter | CLI Argument | Environment Variable | Default |
|-----------|-------------|---------------------|---------|
| Source Stream ARN | `--source-stream-arn` | `SOURCE_STREAM_ARN` | `arn:aws:kinesis:us-east-1:123456789012:stream/source-stream` |
| Target Stream Name | `--target-stream-name` | `TARGET_STREAM_NAME` | `target-stream` |
| AWS Region | `--aws-region` | `AWS_REGION` | `us-east-1` |

## Running the Application

### On Amazon Managed Service for Apache Flink

1. Build the application JAR:
   ```bash
   mvn clean package
   ```
2. Upload `target/flink-anomaly-detection-1.0.0.jar` to an S3 bucket.
3. Create a Managed Flink application pointing to the S3 JAR location.
4. Configure the application with the appropriate runtime properties:
   - `source-stream-arn` -- the ARN of your source Kinesis Data Stream
   - `target-stream-name` -- the name of your target Kinesis Data Stream
   - `aws-region` -- the AWS region where your streams are located

### On a Local Flink Cluster

1. Start a local Flink cluster (requires Flink 1.20 installed):
   ```bash
   $FLINK_HOME/bin/start-cluster.sh
   ```
2. Submit the job:
   ```bash
   $FLINK_HOME/bin/flink run \
     target/flink-anomaly-detection-1.0.0.jar \
     --source-stream-arn arn:aws:kinesis:us-east-1:123456789012:stream/my-source-stream \
     --target-stream-name my-target-stream \
     --aws-region us-east-1
   ```

### Using Environment Variables

```bash
export SOURCE_STREAM_ARN=arn:aws:kinesis:us-east-1:123456789012:stream/my-source-stream
export TARGET_STREAM_NAME=my-target-stream
export AWS_REGION=us-east-1

$FLINK_HOME/bin/flink run target/flink-anomaly-detection-1.0.0.jar
```

## Sample Events

### Input: Normal Network Event

Events with a high packet count (>= 10) are considered normal traffic and will not contribute to attack detection as fragment events:

```json
{
  "event_type": "GET",
  "ip_src": "172.16.0.25",
  "ip_dst": "10.0.2.100",
  "port_src": "80",
  "port_dst": "443",
  "ip_proto": "TCP",
  "timestamp_start": 1703875200000,
  "timestamp_end": 1703875200010,
  "packets": 250,
  "bytes": 1024,
  "writer_id": "ENI-b5c6d7e8-x2",
  "text": "Normal traffic from 172.16.0.25 to 10.0.2.100"
}
```

### Input: Anomalous Network Event (Low-Packet Fragment)

Events with fewer than 10 packets are treated as potential attack fragments:

```json
{
  "event_type": "POST",
  "ip_src": "192.168.1.100",
  "ip_dst": "10.0.1.50",
  "port_src": "443",
  "port_dst": "8080",
  "ip_proto": "UDP",
  "timestamp_start": 1703875200000,
  "timestamp_end": 1703875200010,
  "packets": 1,
  "bytes": 32,
  "writer_id": "ENI-a1b2c3d4-x3",
  "text": "Anomalous data pattern detected from 192.168.1.100 to 10.0.1.50"
}
```

### Output: Attack Analysis

When an attack pattern is detected, the following JSON is written to the target stream:

```json
{
  "attacker_ip": "192.168.1.100",
  "target_ip": "10.0.1.50",
  "attack_start_time": 1703875200000,
  "attack_end_time": 1703875260010,
  "attack_duration_ms": 60010,
  "fragment_count": 15,
  "avg_fragment_size": 32.0,
  "size_reduction_percentage": 96.9,
  "summary": "Attack detected from 192.168.1.100 to 10.0.1.50: 15 fragments over 60010ms, avg fragment size 32.0 bytes, 96.9% size reduction"
}
```

## Testing

The project includes 14 tests across three test classes.

### Run All Tests

```bash
mvn test
```

### Test Classes

- **`AnomalyDetectorTest`** (6 tests) -- validates the core detection logic using Flink's `KeyedOneInputStreamOperatorTestHarness`, covering valid attack patterns, insufficient fragments, time window expiration, missing low-packet events, state cleanup via timers, and multiple sequential attacks.

- **`SerializationTest`** (5 tests) -- verifies JSON serialization and deserialization of `NetworkEvent` and `AttackAnalysis` objects, including round-trip consistency and handling of unknown fields.

- **`StreamingJobIntegrationTest`** (3 tests) -- end-to-end pipeline tests using Flink's `MiniCluster`, validating that attack patterns are correctly detected through the full pipeline, that normal traffic produces no output, and that mixed traffic with multiple destination IPs is handled correctly.

### Run a Specific Test Class

```bash
mvn test -Dtest=AnomalyDetectorTest
mvn test -Dtest=SerializationTest
mvn test -Dtest=StreamingJobIntegrationTest
```
