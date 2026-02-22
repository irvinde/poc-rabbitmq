# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Purpose

PoC for transferring PDF files (up to 50 MB) via MinIO + RabbitMQ with end-to-end SHA-256 integrity validation.

**Flow:** Producer uploads PDF to MinIO → sends JSON (URL + hash) to RabbitMQ → Consumer downloads from MinIO → recalculates hash → saves integrity report.

## Runtime Environment

- **Java: 1.8** (Java 8, tested with 1.8.0_45 — no Java 9+ APIs allowed)
- **No Docker** — services run on a remote server, apps run locally
- **Services:**
  - MinIO API: `http://192.168.48.201:9000` | Console: `http://192.168.48.201:9001`
  - RabbitMQ AMQP: `192.168.48.201:5672` | Management: `http://192.168.48.201:15672`
  - Bucket: `pdf` | Queue: `QPDF` | Exchange: `XPDF` | Routing key: `pdf`

## Build Commands

No Docker. All local Maven builds:

```cmd
cd producer
mvn clean package -DskipTests

cd consumer
mvn clean package -DskipTests
```

Both produce fat JARs via `maven-shade-plugin` in `target/`.

## Run Commands

```cmd
rem Start consumer first (listens for messages)
java -jar consumer\target\message-consumer-2.0.0.jar

rem Start producer (watches data/incoming)
java -jar producer\target\message-producer-2.0.0.jar

rem Generate test PDFs: [total] [batchSize] [minMB] [maxMB] [filesPerSec]
java -jar producer\target\message-producer-2.0.0.jar generate 20 10 1 5 3

rem Generate integrity comparison report
java -jar consumer\target\message-consumer-2.0.0.jar compare
```

## Architecture

**Producer** ([producer/src/.../ProducerApplication.java](producer/src/main/java/com/rabbitmq/solution/producer/ProducerApplication.java)):
- Polls `data/incoming` via WatchService for `.pdf` files
- Thread pool (default 4 threads, `PRODUCER_THREADS` env var) for parallel processing
- Per file: read bytes → SHA-256 → upload to MinIO → publish JSON to `QPDF` → move to `data/processed`
- JSON message: `{messageId, filename, minioObject, checksum, sizeBytes, timestamp}`
- Each thread creates its own RabbitMQ Channel (channels are not thread-safe)

**Consumer** ([consumer/src/.../ConsumerApplication.java](consumer/src/main/java/com/rabbitmq/solution/consumer/ConsumerApplication.java)):
- Listens to `QPDF` with configurable prefetch (`CONSUMER_PREFETCH`, default 5)
- ExecutorService pool (`CONSUMER_THREADS`, default 5) dispatches message processing
- Per message: parse JSON → download from MinIO → SHA-256 → compare → save to `data/output`
- Duplicate detection via in-memory `messageId` set

**PdfGenerator** ([producer/src/.../PdfGenerator.java](producer/src/main/java/com/rabbitmq/solution/producer/PdfGenerator.java)):
- Generates synthetic PDFs (valid header/footer, pattern-filled content)
- Pre-generates into `data/preload`, then copies to `data/incoming` at a configurable rate

**ReportComparator** ([consumer/src/.../ReportComparator.java](consumer/src/main/java/com/rabbitmq/solution/consumer/ReportComparator.java)):
- Joins `report_producer.csv` and `report_consumer.csv` by `messageId`
- Outputs `report_final.csv` with INTEGRITY_OK / INTEGRITY_FAIL / NOT_RECEIVED per file

## Java 8 Constraints

These Java 9+ APIs must NOT be used:
- `HexFormat` (Java 17) → use `String.format("%02x", b)` loop
- `Stream.toList()` (Java 16) → use `collect(Collectors.toList())` or manual list
- `List.of()` / `Map.of()` (Java 9) → use `new ArrayList<>()` / `new HashMap<>()`
- `InputStream.readAllBytes()` (Java 9) → use `ByteArrayOutputStream` + loop
- Text blocks, `var`, records (Java 14+)

## Data Directories (relative to working directory)

| Directory | Purpose |
|---|---|
| `data/incoming` | Drop PDFs here; producer picks them up |
| `data/processed` | Producer moves files here after sending |
| `data/preload` | PdfGenerator stores pre-generated files here |
| `data/output` | Consumer saves validated PDFs here |
| `data/reports` | CSV reports for both producer and consumer |

## Key Configuration (env vars)

| Variable | Default |
|---|---|
| `RABBITMQ_HOST` | `192.168.48.201` |
| `RABBITMQ_USER` / `RABBITMQ_PASSWORD` | `guest` / `guest` |
| `MINIO_ENDPOINT` | `http://192.168.48.201:9000` |
| `MINIO_ACCESS_KEY` / `MINIO_SECRET_KEY` | `minioadmin` / `minioadmin` |
| `MINIO_BUCKET` | `pdf` |
| `PRODUCER_THREADS` | `4` |
| `CONSUMER_PREFETCH` / `CONSUMER_THREADS` | `5` / `5` |
