package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/thehvshah97/msgbridge/configloader"
	"github.com/thehvshah97/msgbridge/connectors/file"
	httpconn "github.com/thehvshah97/msgbridge/connectors/http"
	"github.com/thehvshah97/msgbridge/connectors/kafka"
	natsconn "github.com/thehvshah97/msgbridge/connectors/nats"
	"github.com/thehvshah97/msgbridge/connectors/rabbitmq"
	"github.com/thehvshah97/msgbridge/connectors/redisstreams"
	"github.com/thehvshah97/msgbridge/connectors/sqs"
	"github.com/thehvshah97/msgbridge/connectors/stdout"
	"github.com/thehvshah97/msgbridge/core"
	"github.com/thehvshah97/msgbridge/replay"
)

func main() {
	dlqPath := flag.String("dlq", "output/orders-dlq.jsonl", "path to DLQ JSONL file")
	configPath := flag.String("config", "", "pipeline config JSON/YAML whose sink receives replayed messages")
	addr := flag.String("addr", "127.0.0.1:8080", "listen address for the replay web UI")
	rate := flag.Float64("rate", 0, "default replay rate limit in messages/sec (0 = unlimited)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if *configPath == "" {
		logger.Error("-config is required (pipeline config specifying target sink)")
		os.Exit(1)
	}

	cfg, err := configloader.Load(*configPath)
	if err != nil {
		logger.Error("failed to load config", "err", err)
		os.Exit(1)
	}

	reg := core.NewRegistry()
	reg.RegisterSink("stdout", stdout.NewSink)
	reg.RegisterSink("file", file.NewSink)
	reg.RegisterSink("kafka", kafka.NewSink)
	reg.RegisterSink("sqs", sqs.NewSink)
	reg.RegisterSink("redis", redisstreams.NewSink)
	reg.RegisterSink("rabbitmq", rabbitmq.NewSink)
	reg.RegisterSink("nats", natsconn.NewSink)
	reg.RegisterSink("http", httpconn.NewSink)

	var sink core.Sink
	if len(cfg.Sinks) > 0 {
		targets := make([]core.SinkTarget, 0, len(cfg.Sinks))
		for _, sc := range cfg.Sinks {
			s, err := reg.NewSink(core.ComponentConfig{Type: sc.Type, Config: sc.Config})
			if err != nil {
				logger.Error("failed to create replay sink", "sink", sc.Name, "err", err)
				os.Exit(1)
			}
			targets = append(targets, core.SinkTarget{Name: sc.Name, Sink: s, Match: sc.When})
		}
		sink = core.NewFanoutSink(targets)
	} else {
		sink, err = reg.NewSink(cfg.Sink)
		if err != nil {
			logger.Error("failed to create replay sink", "err", err)
			os.Exit(1)
		}
	}
	defer func() { _ = sink.Close() }()

	replaySrv := replay.NewServer(*dlqPath, sink)
	replaySrv.SetDefaultRate(*rate)
	srv := &http.Server{
		Addr:              *addr,
		Handler:           replaySrv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		logger.Info("replay UI listening", "url", "http://"+*addr, "dlq", *dlqPath)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("replay UI server error", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}
