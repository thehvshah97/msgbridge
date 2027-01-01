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
	"github.com/thehvshah97/msgbridge/connectors/kafka"
	natsconn "github.com/thehvshah97/msgbridge/connectors/nats"
	"github.com/thehvshah97/msgbridge/connectors/rabbitmq"
	"github.com/thehvshah97/msgbridge/connectors/redisstreams"
	"github.com/thehvshah97/msgbridge/connectors/sqs"
	"github.com/thehvshah97/msgbridge/connectors/stdin"
	"github.com/thehvshah97/msgbridge/connectors/stdout"
	"github.com/thehvshah97/msgbridge/core"
	prommetrics "github.com/thehvshah97/msgbridge/observability/prometheus"
	"github.com/thehvshah97/msgbridge/transforms/contains"
	"github.com/thehvshah97/msgbridge/transforms/jsonremap"
	"github.com/thehvshah97/msgbridge/transforms/route"
)

func main() {
	configPath := flag.String("config", "examples/stdin-to-stdout.json", "path to pipeline config JSON or YAML file")
	metricsAddr := flag.String("metrics-addr", "", "optional HTTP listen address for Prometheus /metrics and /healthz (e.g. :9090)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg, err := configloader.Load(*configPath)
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
	// Sinks
	reg.RegisterSink("stdout", stdout.NewSink)
	reg.RegisterSink("file", file.NewSink)
	reg.RegisterSink("kafka", kafka.NewSink)
	reg.RegisterSink("sqs", sqs.NewSink)
	reg.RegisterSink("redis", redisstreams.NewSink)
	reg.RegisterSink("rabbitmq", rabbitmq.NewSink)
	reg.RegisterSink("nats", natsconn.NewSink)
	// Transforms
	reg.RegisterTransform("contains", contains.New)
	reg.RegisterTransform("json_remap", jsonremap.New)
	reg.RegisterTransform("route", route.New)

	pipeline, err := core.BuildPipeline(cfg, reg, logger)
	if err != nil {
		logger.Error("failed to build pipeline", "err", err)
		os.Exit(1)
	}

	// Cancel ctx cleanly on Ctrl+C or SIGTERM so sources/sinks can close gracefully.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *metricsAddr != "" {
		rec := prommetrics.New(nil)
		pipeline.Metrics = rec
		go func() {
			logger.Info("metrics server listening", "addr", *metricsAddr)
			if err := rec.Serve(ctx, *metricsAddr); err != nil {
				logger.Error("metrics server error", "err", err)
			}
		}()
	}

	if err := pipeline.Run(ctx); err != nil {
		logger.Error("pipeline exited with error", "err", err)
		os.Exit(1)
	}
}
