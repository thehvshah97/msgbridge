package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/thehvshah97/msgbridge/connectors/file"
	"github.com/thehvshah97/msgbridge/connectors/kafka"
	"github.com/thehvshah97/msgbridge/connectors/sqs"
	"github.com/thehvshah97/msgbridge/connectors/stdin"
	"github.com/thehvshah97/msgbridge/connectors/stdout"
	"github.com/thehvshah97/msgbridge/core"
	"github.com/thehvshah97/msgbridge/transforms/contains"
	"github.com/thehvshah97/msgbridge/transforms/jsonremap"
	"github.com/thehvshah97/msgbridge/transforms/route"
)

func main() {
	configPath := flag.String("config", "examples/stdin-to-stdout.json", "path to pipeline config JSON file")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg, err := core.LoadPipelineConfig(*configPath)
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
	// Sinks
	reg.RegisterSink("stdout", stdout.NewSink)
	reg.RegisterSink("file", file.NewSink)
	reg.RegisterSink("kafka", kafka.NewSink)
	reg.RegisterSink("sqs", sqs.NewSink)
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

	if err := pipeline.Run(ctx); err != nil {
		logger.Error("pipeline exited with error", "err", err)
		os.Exit(1)
	}
}
