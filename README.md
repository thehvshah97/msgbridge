# msgbridge

An extensible, any-to-any message bridge built in Go.

Instead of maintaining an N×M matrix of one-off broker glue scripts (`Kafka → SQS`, `SQS → Kafka`, `Redis → RabbitMQ`, ...), every connector translates to and from a single canonical `core.Message` envelope while `core/` stays **zero-dependency** (Go standard library only):

```text
[Source] ──► core.Message ──► [Transform...] ──► core.Message ──► [Sink(s)]
 (N inputs)                     (0 / 1 / N)                       (M outputs)
```

## Capabilities

- **Connectors:** Kafka (`franz-go`), AWS SQS (AWS SDK v2 + LocalStack), Redis Streams (`go-redis`), RabbitMQ (`amqp091-go`), NATS (`nats.go`), plus `file`, `stdin`, and `stdout`.
- **Transforms:** `contains` (substring filter), `json_remap` (dotted field mapping, static `set`, `drop`, header/key promotion, `json.Number` precision), and `route` (field/header rule matching with `default` or `drop_unmatched`).
- **Fan-out & Routing:** Deliver concurrently to multiple `sinks` with optional header-based `when` predicates (AND semantics).
- **Micro-batching:** Optional `core.BatchSink` batching (SQS `SendMessageBatch`, Kafka `ProduceSync`, Redis Streams) with `*core.BatchError` partial-failure tracking so only failed entries are retried or sent to the DLQ.
- **Reliability:** Equal-jitter exponential backoff retries (cloning each message per attempt), dead-letter queue routing with diagnostic `dlq.*` headers, bounded worker concurrency, and two-context graceful drain on `SIGINT`/`SIGTERM`.
- **Config & Ops:** JSON and YAML (`.yaml`/`.yml`) pipeline configs, Prometheus metrics (`/metrics` and `/healthz`), and a local DLQ replay web UI (`cmd/replay`).

## Project Layout

```text
msgbridge/
├── cmd/
│   ├── bridge/              # CLI entrypoint: loads JSON/YAML config, registers plugins, runs pipeline
│   └── replay/              # Local web UI + HTTP API for inspecting and replaying DLQ JSONL files
├── configloader/            # YAML (.yaml/.yml) + JSON pipeline config loader (keeps core zero-dep)
├── core/                    # Zero external dependencies
│   ├── message.go           # Canonical Message envelope, Clone(), and AckFunc
│   ├── interfaces.go        # Source, Sink, BatchSink, and Transform contracts
│   ├── metrics.go           # Zero-dep Metrics hook interface + NoopMetrics
│   ├── batch.go             # BatchError for per-entry partial batch failures
│   ├── fanout.go            # Multi-sink FanoutSink with header-based routing
│   ├── registry.go          # Name -> factory registry (late-bound json.RawMessage)
│   ├── config.go            # JSON pipeline config loader + validation
│   ├── pipeline.go          # Runner loop, retries, DLQ, batching, drain, metrics
│   └── *_test.go            # Pipeline, reliability, and batching unit tests
├── connectors/
│   ├── stdin/               # Read lines from stdin
│   ├── stdout/              # Write messages to stdout ("raw" or "json", mutex-safe)
│   ├── file/                # Read/append files (raw lines or JSONL envelope, mutex-safe)
│   ├── kafka/               # Kafka Source & Sink (manual offset commit, BatchSink)
│   ├── sqs/                 # SQS Source & Sink (DeleteMessage on Ack, FIFO, SendMessageBatch)
│   ├── redisstreams/        # Redis Streams Source & Sink (XReadGroup/XAck, XAdd, BatchSink)
│   ├── rabbitmq/            # RabbitMQ Source & Sink (manual Ack/Nack requeue, persistent delivery)
│   └── nats/                # NATS Source & Sink (queue groups, header propagation)
├── observability/
│   └── prometheus/          # Prometheus core.Metrics recorder + /metrics & /healthz server
├── replay/                  # DLQ JSONL loader + replay web UI/API
├── transforms/
│   ├── contains/            # Substring filter transform
│   ├── jsonremap/           # JSON field remapping, static set, drop, header/key extraction
│   └── route/               # Header/field-based routing label assignment
├── examples/                # Runnable JSON & YAML pipeline configs
└── docker-compose.yml       # Local Kafka + LocalStack (+ Redis/RabbitMQ/NATS via --profile extras)
```

## Quickstart

### Local Terminal (No Docker Required)

```bash
# Run all 46 unit tests with the race detector
go test -race -v ./...

# Pipe lines straight through stdin -> stdout
printf "hello\nworld\n" | go run ./cmd/bridge -config examples/stdin-to-stdout.json

# Filter lines containing "error" and append JSONL envelopes to output/errors.jsonl
printf "info: ok\nerror: timeout\ninfo: done\n" | go run ./cmd/bridge -config examples/stdin-filter-to-file.json
cat output/errors.jsonl

# Remap JSON fields, attach route headers, and fan out to multiple sinks
printf '{"order_id":1,"status":"paid","total":49}\n{"order_id":2,"status":"failed","total":12}\n' \
  | go run ./cmd/bridge -config examples/stdin-remap-route-fanout.json
```

### Kafka ↔ SQS with Docker Compose

Requires Docker (e.g., Docker Desktop, OrbStack, or Colima).

```bash
# 1. Start local Kafka (localhost:9092) and LocalStack SQS (localhost:4566)
docker compose up -d

# 2. Create the SQS queue in LocalStack
docker exec msgbridge-localstack awslocal sqs create-queue --queue-name orders

# 3. Start the Kafka -> SQS bridge
go run ./cmd/bridge -config examples/kafka-to-sqs.json

# 4. In another terminal, publish a message to Kafka
docker exec -i msgbridge-kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic orders <<< '{"order_id":1,"status":"paid"}'

# 5. Inspect what arrived in SQS (or run examples/sqs-to-stdout.json)
docker exec msgbridge-localstack awslocal sqs receive-message \
  --queue-url http://localhost:4566/000000000000/orders
```

You can run the reverse flow with [examples/sqs-to-kafka.json](examples/sqs-to-kafka.json), or bring up Redis, RabbitMQ, and NATS as well:

```bash
docker compose --profile extras up -d
go run ./cmd/bridge -config examples/redis-to-rabbitmq.yaml
go run ./cmd/bridge -config examples/nats-to-stdout.yaml
```

## Reliability, Batching & Config

All reliability and batching settings are optional in `PipelineConfig` (omitting them preserves sequential defaults: 1 attempt, no DLQ, concurrency 1, `30s` shutdown timeout). Both JSON and YAML (`.yaml`/`.yml`) configs are supported via `-config`.

See [examples/kafka-to-sqs-reliable.json](examples/kafka-to-sqs-reliable.json) and [examples/kafka-to-sqs-batched.json](examples/kafka-to-sqs-batched.json):

```json
{
  "dlq": {
    "type": "file",
    "config": { "path": "output/orders-dlq.jsonl", "format": "json" }
  },
  "retry": {
    "max_attempts": 3,
    "initial_delay": "200ms",
    "max_delay": "5s"
  },
  "batch": {
    "size": 10,
    "flush_interval": "100ms"
  },
  "concurrency": 4,
  "buffer_size": 40,
  "shutdown_timeout": "30s"
}
```

- **Retries:** Transform and sink errors retry with exponential backoff and equal jitter (`[delay/2, delay)`), cloning the message per attempt so mutating transforms never corrupt later retries or DLQ records.
- **DLQ:** After retries are exhausted, the original unmutated message is written to `dlq` with `dlq.error`, `dlq.attempts`, `dlq.pipeline`, and `dlq.timestamp` headers, and the source receives `Ack(nil)` so poison pills do not block the stream. If the DLQ write fails (or no DLQ is configured), the source receives `Ack(err)` and the pipeline stops. (Note: SQS caps message attributes at 10 per message.)
- **Batching:** Groups up to `batch.size` messages (or flushes every `batch.flush_interval`) into `core.BatchSink.WriteBatch`. Partial failures return `*core.BatchError` so succeeded items are acked immediately and only failed indices are retried or DLQ'd.
- **Bounded concurrency:** A shared worker pool processes up to `concurrency` messages through a bounded `buffer_size` queue (ordering is not guaranteed when `concurrency > 1`). The `file` and `stdout` sinks guard concurrent writes with a mutex.
- **Graceful drain:** On `SIGINT`/`SIGTERM`, reading stops immediately (nacking unstarted messages) while in-flight workers finish transforms, retries, sink/DLQ writes, and acks up to `shutdown_timeout`.

## Observability & DLQ Replay UI

- **Prometheus metrics:** Pass `-metrics-addr :9090` to expose `/metrics` and `/healthz`:
  - `msgbridge_messages_processed_total`
  - `msgbridge_messages_dlq_total`
  - `msgbridge_messages_failed_total`
  - `msgbridge_messages_retried_total`
  - `msgbridge_message_duration_seconds`
  - `msgbridge_batch_size`
- **DLQ Replay UI:** Inspect, filter, and replay JSONL DLQ records to any registered sink (stripping `dlq.*` headers by default):

```bash
# Run with Prometheus metrics enabled
printf "hello\n" | go run ./cmd/bridge -config examples/stdin-to-stdout.yaml -metrics-addr :9090

# Launch the DLQ replay web UI at http://127.0.0.1:8080
go run ./cmd/replay -dlq output/orders-dlq.jsonl -config examples/kafka-to-sqs.json -addr 127.0.0.1:8080
```

## Delivery Guarantees & Ack Propagation

- **Kafka:** Auto-commit is disabled (`kgo.DisableAutoCommit()`). Offsets commit only when `Ack(nil)` is called after sink delivery (or after a transform drops a message).
- **SQS:** Messages are deleted via `DeleteMessage` only when `Ack(nil)` is called. On failure, messages become visible again after `visibility_timeout`.
- **Redis Streams:** Reads via `XReadGroup` and acknowledges via `XAck` only on `Ack(nil)`.
- **RabbitMQ:** Uses manual `Ack` on success and `Nack(requeue)` on failure.
- **NATS:** Subject pub/sub with optional `queue_group` and header/key/ID propagation.
- **Shutdown safety:** Kafka and SQS ack callbacks use a fresh 5s timeout context so messages already written to a sink still commit cleanly during graceful shutdown.

## Format Note

- `"raw"` writes `msg.Payload` bytes directly.
- `"json"` writes the full `core.Message` envelope as JSONL (Go base64-encodes `[]byte` payloads so binary formats like Avro/Protobuf stay lossless).

## Adding a Connector

1. Create a package under `connectors/<name>/`.
2. Implement `core.Source` (`Read`, `Close`) and/or `core.Sink` (`Write`, `Close`) — and optionally `core.BatchSink` (`WriteBatch`).
3. Provide a constructor matching `core.SourceFactory` or `core.SinkFactory`.
4. Register it in `cmd/bridge/main.go`.

`core/` never needs to change or import the broker SDK.

## Install & Use

### As a Go library

```bash
go get github.com/thehvshah97/msgbridge@v0.1.0
```

```go
import (
    "github.com/thehvshah97/msgbridge/connectors/kafka"
    "github.com/thehvshah97/msgbridge/connectors/sqs"
    "github.com/thehvshah97/msgbridge/core"
)
```

### As a CLI (`go install` or GitHub Release binary)

```bash
# Via Go toolchain
go install github.com/thehvshah97/msgbridge/cmd/bridge@v0.1.0

# Or download a prebuilt binary from:
# https://github.com/thehvshah97/msgbridge/releases
```

### As a Docker image

```bash
docker run --rm -v "$(pwd)/pipeline.json:/pipeline.json:ro" \
  ghcr.io/thehvshah97/msgbridge:v0.1.0 -config /pipeline.json
```

### Cutting a Release

Pushing any `v*` tag triggers [release.yml](.github/workflows/release.yml) to publish cross-platform binaries via GoReleaser and a multi-arch (`linux/amd64`, `linux/arm64`) image to GHCR:

```bash
git tag v0.2.0
git push origin v0.2.0
```

## License

[MIT](LICENSE)
