package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/thehvshah97/msgbridge/configloader"
	"github.com/thehvshah97/msgbridge/connectors/file"
	httpconn "github.com/thehvshah97/msgbridge/connectors/http"
	"github.com/thehvshah97/msgbridge/connectors/kafka"
	natsconn "github.com/thehvshah97/msgbridge/connectors/nats"
	"github.com/thehvshah97/msgbridge/connectors/rabbitmq"
	"github.com/thehvshah97/msgbridge/connectors/redisstreams"
	"github.com/thehvshah97/msgbridge/connectors/sqs"
	"github.com/thehvshah97/msgbridge/connectors/stdin"
	"github.com/thehvshah97/msgbridge/connectors/stdout"
	"github.com/thehvshah97/msgbridge/core"
	prommetrics "github.com/thehvshah97/msgbridge/observability/prometheus"
	"github.com/thehvshah97/msgbridge/observability/tracing"
	"github.com/thehvshah97/msgbridge/transforms/contains"
	"github.com/thehvshah97/msgbridge/transforms/dedupe"
	"github.com/thehvshah97/msgbridge/transforms/jsonremap"
	"github.com/thehvshah97/msgbridge/transforms/jsonschema"
	"github.com/thehvshah97/msgbridge/transforms/ratelimit"
	"github.com/thehvshah97/msgbridge/transforms/route"
)

func main() {
	configPath := flag.String("config", "examples/stdin-to-stdout.json", "path to single or multi-pipeline config JSON/YAML file")
	metricsAddr := flag.String("metrics-addr", "", "optional HTTP listen address for Prometheus /metrics and /healthz (e.g. :9090)")
	traceLog := flag.Bool("trace", false, "enable W3C traceparent propagation and structured span logging")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfgs, err := configloader.LoadMulti(*configPath)
	if err != nil {
		logger.Error("failed to load config", "err", err)
		os.Exit(1)
	}

	reg := core.NewRegistry()
	// Sources
	reg.RegisterSource("stdin", stdin.NewSource)
	reg.RegisterSource("file", file.NewSource)
	reg.RegisterSource("kafka", kafka.NewSource)
	reg.RegisterSource("sqs", sqs.NewSource)
	reg.RegisterSource("redis", redisstreams.NewSource)
	reg.RegisterSource("rabbitmq", rabbitmq.NewSource)
	reg.RegisterSource("nats", natsconn.NewSource)
	reg.RegisterSource("http", httpconn.NewSource)
	// Sinks
	reg.RegisterSink("stdout", stdout.NewSink)
	reg.RegisterSink("file", file.NewSink)
	reg.RegisterSink("kafka", kafka.NewSink)
	reg.RegisterSink("sqs", sqs.NewSink)
	reg.RegisterSink("redis", redisstreams.NewSink)
	reg.RegisterSink("rabbitmq", rabbitmq.NewSink)
	reg.RegisterSink("nats", natsconn.NewSink)
	reg.RegisterSink("http", httpconn.NewSink)
	// Transforms
	reg.RegisterTransform("contains", contains.New)
	reg.RegisterTransform("json_remap", jsonremap.New)
	reg.RegisterTransform("route", route.New)
	reg.RegisterTransform("dedupe", dedupe.New)
	reg.RegisterTransform("json_schema", jsonschema.New)
	reg.RegisterTransform("rate_limit", ratelimit.New)

	var metricsRec *prommetrics.Recorder
	if *metricsAddr != "" {
		metricsRec = prommetrics.New(nil)
	}

	var tracer core.Tracer
	if *traceLog {
		tracer = tracing.New(func(s tracing.Span) {
			logger.Info("span",
				"pipeline", s.Pipeline,
				"trace_id", s.TraceID,
				"span_id", s.SpanID,
				"parent_span_id", s.ParentSpanID,
				"message_id", s.MessageID,
				"duration", s.Duration,
				"err", s.Error,
			)
		})
	}

	pipelines := make([]*core.Pipeline, 0, len(cfgs))
	for _, cfg := range cfgs {
		p, err := core.BuildPipeline(cfg, reg, logger)
		if err != nil {
			logger.Error("failed to build pipeline", "pipeline", cfg.Name, "err", err)
			os.Exit(1)
		}
		if metricsRec != nil {
			p.Metrics = metricsRec
		}
		if tracer != nil {
			p.Tracer = tracer
		}
		pipelines = append(pipelines, p)
	}

	// Cancel ctx cleanly on Ctrl+C or SIGTERM so sources/sinks can close gracefully.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if metricsRec != nil {
		go func() {
			logger.Info("metrics server listening", "addr", *metricsAddr)
			if err := metricsRec.Serve(ctx, *metricsAddr); err != nil {
				logger.Error("metrics server error", "err", err)
			}
		}()
	}

	if err := core.RunAll(ctx, pipelines); err != nil {
		logger.Error("pipeline exited with error", "err", err)
		os.Exit(1)
	}
}
