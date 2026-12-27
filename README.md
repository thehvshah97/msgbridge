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
├── cmd/bridge/              # CLI entrypoint: loads config, registers plugins, runs pipeline
├── core/                    # Zero broker dependencies
│   ├── message.go           # Canonical Message envelope + AckFunc
│   ├── interfaces.go        # Source, Sink, Transform contracts
│   ├── registry.go          # Name -> factory registry
│   ├── config.go            # JSON pipeline config loader
│   ├── pipeline.go          # Runner loop + ack propagation
│   └── pipeline_test.go     # Unit tests
├── connectors/
│   ├── stdin/               # Read lines from stdin
│   ├── stdout/              # Write messages to stdout ("raw" or "json")
│   └── file/                # Read/append files (raw lines or JSONL envelope)
├── transforms/
│   └── contains/            # Starter filter keeping messages matching a substring
└── examples/                # Runnable pipeline configs
```

## Quickstart

Phase 1 uses only the Go standard library (zero external dependencies).

```bash
# Run unit tests
go test -v ./...

# Pipe lines straight through stdin -> stdout
printf "hello\nworld\n" | go run ./cmd/bridge -config examples/stdin-to-stdout.json

# Filter lines containing "error" and append JSONL envelopes to output/errors.jsonl
printf "info: ok\nerror: timeout\ninfo: done\n" | go run ./cmd/bridge -config examples/stdin-filter-to-file.json
cat output/errors.jsonl
```

## Format Note

- `"raw"` writes `msg.Payload` bytes directly.
- `"json"` writes the full `core.Message` envelope as JSONL (note: Go encodes `[]byte` payloads as base64 so binary formats like Avro/Protobuf stay lossless).

## How to Add a New Connector

1. Create a package under `connectors/<name>/`.
2. Implement `core.Source` (`Read`, `Close`) and/or `core.Sink` (`Write`, `Close`).
3. Provide a constructor matching `core.SourceFactory` or `core.SinkFactory`.
4. Register it in `cmd/bridge/main.go`.

The `core/` package never needs to know about your new broker.

## Roadmap

- [x] **Phase 1:** Core contracts, registry, pipeline runner, `stdin`/`stdout`/`file`, starter filter transform
- [ ] **Phase 2:** Real broker pair — Kafka source → SQS sink (via Docker Compose + LocalStack)
- [ ] **Phase 3:** Reliability — retries with exponential backoff, dead-letter queue (DLQ), bounded concurrency, graceful drain
- [ ] **Phase 4:** Transforms & throughput — JSON remap/routing, fan-out to multiple sinks, batching (`SendMessageBatch`)
- [ ] **Phase 5:** Extras — RabbitMQ / Redis Streams / NATS, YAML configs, Prometheus/OTel metrics, replay UI
