# msgbridge

An extensible, any-to-any message bridge built in Go for learning distributed messaging patterns.

Instead of writing N×M integrations (`Kafka -> SQS`, `Kafka -> RabbitMQ`, ...), every connector translates to and from a single canonical `core.Message` envelope:

```text
[Source] ──► core.Message ──► [Transform...] ──► core.Message ──► [Sink]
 (N inputs)                     (0 / 1 / N)                       (M outputs)
```

## Project Layout

```text
msgbridge/
├── cmd/
│   ├── bridge/              # CLI entrypoint: loads JSON/YAML config, registers plugins, runs pipeline
│   └── replay/              # Local web UI + HTTP API for inspecting and replaying DLQ JSONL files
├── configloader/            # YAML (.yaml/.yml) + JSON pipeline config loader (keeps core zero-dep)
├── core/                    # Zero broker dependencies
│   ├── message.go           # Canonical Message envelope + AckFunc
│   ├── interfaces.go        # Source, Sink, BatchSink, Transform contracts
│   ├── metrics.go           # Zero-dep Metrics hook interface + NoopMetrics
│   ├── batch.go             # BatchError for partial batch failures
│   ├── fanout.go            # Multi-sink FanoutSink with header-based routing
│   ├── registry.go          # Name -> factory registry
│   ├── config.go            # JSON pipeline config loader + validation
│   ├── pipeline.go          # Runner loop, retries, DLQ, batching, drain, metrics
│   └── pipeline_test.go     # Unit tests
├── connectors/
│   ├── stdin/               # Read lines from stdin
│   ├── stdout/              # Write messages to stdout ("raw" or "json")
│   ├── file/                # Read/append files (raw lines or JSONL envelope)
│   ├── kafka/               # Kafka Source & Sink (franz-go, manual offset commit on Ack)
│   ├── sqs/                 # SQS Source & Sink (AWS SDK v2, LocalStack support, SendMessageBatch)
│   ├── redisstreams/        # Redis Streams Source & Sink (go-redis, consumer groups, XAck on Ack)
│   ├── rabbitmq/            # RabbitMQ Source & Sink (amqp091-go, manual Ack/Nack requeue)
│   └── nats/                # NATS Source & Sink (nats.go, queue groups, header propagation)
├── observability/
│   └── prometheus/          # Prometheus core.Metrics recorder + /metrics & /healthz server
├── replay/                  # DLQ JSONL loader + replay web UI/API
├── transforms/
│   ├── contains/            # Starter filter keeping messages matching a substring
│   ├── jsonremap/           # JSON field remapping, static set, drop, header/key extraction
│   └── route/               # Header/field-based routing label assignment
├── examples/                # Runnable JSON & YAML pipeline configs
└── docker-compose.yml       # Local Kafka + LocalStack (+ Redis/RabbitMQ/NATS via --profile extras)
```

## Quickstart (Local Terminal)

```bash
# Run all unit tests (no Docker required)
go test -race -v ./...

# Pipe lines straight through stdin -> stdout
printf "hello\nworld\n" | go run ./cmd/bridge -config examples/stdin-to-stdout.json

# Filter lines containing "error" and append JSONL envelopes to output/errors.jsonl
printf "info: ok\nerror: timeout\ninfo: done\n" | go run ./cmd/bridge -config examples/stdin-filter-to-file.json
cat output/errors.jsonl
```

## Phase 2: Kafka ↔ SQS with Docker Compose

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

You can also run the reverse flow (`examples/sqs-to-kafka.json`) or combine any source with any sink (e.g., `stdin` → `kafka`, `sqs` → `file`, `kafka` → `stdout`).

## Phase 3: Reliability (Retries, DLQ, Concurrency, Graceful Drain)

All reliability settings are optional in `PipelineConfig` (omitting them preserves Phase 1/2 defaults: 1 attempt, no DLQ, concurrency 1, `30s` shutdown timeout).

See [examples/kafka-to-sqs-reliable.json](examples/kafka-to-sqs-reliable.json):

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
  "concurrency": 4,
  "buffer_size": 16,
  "shutdown_timeout": "30s"
}
```

- **Retries:** Transform and sink errors are retried with exponential backoff and equal jitter (`[delay/2, delay)`), cloning the message per attempt so mutating transforms do not corrupt retries.
- **DLQ:** After retries are exhausted, the original unmutated message is written to the configured `dlq` sink with `dlq.error`, `dlq.attempts`, `dlq.pipeline`, and `dlq.timestamp` headers, and the source receives `Ack(nil)` so poison-pill messages do not block the stream. If the DLQ write fails (or no DLQ is configured), the source receives `Ack(err)` and the pipeline stops. (Note: SQS caps message attributes at 10 per message.)
- **Bounded concurrency:** A shared worker pool processes up to `concurrency` messages concurrently with a bounded `buffer_size` queue (no ordering guarantee when `concurrency > 1`). The `file` and `stdout` sinks synchronize concurrent writes with a mutex.
- **Graceful drain:** On `SIGINT`/`SIGTERM`, reading stops immediately while in-flight workers continue finishing transforms, retries, sink/DLQ writes, and acks up to `shutdown_timeout`. If the drain timeout expires, remaining in-flight messages are nacked for redelivery.

## Phase 4: Transforms & Throughput (JSON Remap, Routing, Fan-out, Batching)

See [examples/stdin-remap-route-fanout.json](examples/stdin-remap-route-fanout.json) and [examples/kafka-to-sqs-batched.json](examples/kafka-to-sqs-batched.json).

- **`json_remap` transform:** Remaps dotted JSON fields (`fields`), injects static fields (`set`), removes fields (`drop`), promotes fields to `msg.Headers` (`headers`) or `msg.Key` (`key`), and optionally preserves unmapped input fields (`keep_unmapped`). Uses `json.Number` to keep large integer IDs exact.
- **`route` transform:** Inspects a JSON field (`field`) or existing header (`source_header`), applies `rules`, and writes the matched label to `header` (default `"route"`), with optional `default` fallback or `drop_unmatched: true`.
- **Fan-out & conditional routing (`sinks`):** Use `sinks` instead of `sink` in `PipelineConfig` to deliver messages to multiple sinks concurrently. Omit `when` to broadcast to a sink, or set `"when": { "route": "billing" }` to match headers (AND semantics).
- **Micro-batching (`batch`):** Set `"batch": { "size": 10, "flush_interval": "100ms" }` to group messages before calling `core.BatchSink.WriteBatch`. Implemented by both the SQS sink (`SendMessageBatch`, auto-chunked at SQS's 10-message limit) and the Kafka sink (`ProduceSync`), with partial-failure tracking via `*core.BatchError` so succeeded messages are acked immediately and only failed entries are retried or DLQ'd.

```bash
# Try JSON remap + routing + fan-out locally (no Docker required)
printf '{"id":1,"status":"paid","amount":49}\n{"id":2,"status":"failed","amount":12}\n' \
  | go run ./cmd/bridge -config examples/stdin-remap-route-fanout.json
```

## Phase 5: Extras (Redis Streams, RabbitMQ, NATS, YAML, Prometheus, Replay UI)

- **New connectors (`core` stays zero-dependency):**
  - `redis` (`connectors/redisstreams`): Redis Streams source/sink with consumer groups (`XReadGroup`, `XAck` on `Ack(nil)`), `XAdd` with optional `max_len`, and `BatchSink`.
  - `rabbitmq` (`connectors/rabbitmq`): RabbitMQ source/sink with manual `Ack`/`Nack(requeue)` propagation, optional queue declaration, and persistent delivery.
  - `nats` (`connectors/nats`): NATS source/sink with optional `queue_group` and header/key/ID propagation.
- **YAML configs (`configloader/`):** Pass `.yaml`/`.yml` or `.json` files to `-config` (see [examples/stdin-to-stdout.yaml](examples/stdin-to-stdout.yaml), [examples/redis-to-rabbitmq.yaml](examples/redis-to-rabbitmq.yaml), [examples/nats-to-stdout.yaml](examples/nats-to-stdout.yaml)).
- **Prometheus metrics (`observability/prometheus/`):** Pass `-metrics-addr :9090` to expose `/metrics` and `/healthz` (`msgbridge_messages_processed_total`, `msgbridge_messages_dlq_total`, `msgbridge_messages_failed_total`, `msgbridge_messages_retried_total`, `msgbridge_message_duration_seconds`, `msgbridge_batch_size`).
- **DLQ Replay UI (`cmd/replay/` + `replay/`):** Inspect, filter, and replay JSONL DLQ messages to any registered sink (stripping `dlq.*` headers by default):

```bash
# Start optional Phase 5 brokers (Redis, RabbitMQ, NATS)
docker compose --profile extras up -d

# Run a YAML pipeline with Prometheus metrics enabled
printf "hello\n" | go run ./cmd/bridge -config examples/stdin-to-stdout.yaml -metrics-addr :9090

# Launch the DLQ replay web UI at http://127.0.0.1:8080
go run ./cmd/replay -dlq output/orders-dlq.jsonl -config examples/kafka-to-sqs.json -addr 127.0.0.1:8080
```

## How Ack Propagation Works

- **Kafka source:** Auto-commit is disabled. Offsets are committed only when `Ack(nil)` is called after the Sink confirms delivery.
- **SQS source:** Messages are deleted via `DeleteMessage` only when `Ack(nil)` is called. If the Sink fails, the message becomes visible again after `visibility_timeout`.
- **Both:** Ack callbacks use a fresh 5s timeout context so a message already written to the Sink still completes cleanly during graceful shutdown.

## Format Note

- `"raw"` writes `msg.Payload` bytes directly.
- `"json"` writes the full `core.Message` envelope as JSONL (note: Go encodes `[]byte` payloads as base64 so binary formats like Avro/Protobuf stay lossless).

## How to Add a New Connector

1. Create a package under `connectors/<name>/`.
2. Implement `core.Source` (`Read`, `Close`) and/or `core.Sink` (`Write`, `Close`).
3. Provide a constructor matching `core.SourceFactory` or `core.SinkFactory`.
4. Register it in `cmd/bridge/main.go`.

The `core/` package never needs to know about your new broker.

## Install & Use in Other Projects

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
git tag v0.1.0
git push origin v0.1.0
```

## Roadmap

- [x] **Phase 1:** Core contracts, registry, pipeline runner, `stdin`/`stdout`/`file`, starter filter transform
- [x] **Phase 2:** Real broker pair — Kafka source/sink + SQS source/sink + Docker Compose (Kafka KRaft + LocalStack)
- [x] **Phase 3:** Reliability — retries with exponential backoff, dead-letter queue (DLQ), bounded concurrency, graceful drain
- [x] **Phase 4:** Transforms & throughput — JSON remap/routing, fan-out to multiple sinks, batching (`SendMessageBatch`)
- [x] **Phase 5:** Extras — RabbitMQ / Redis Streams / NATS, YAML configs, Prometheus/OTel metrics, replay UI
