package httpconn

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thehvshah97/msgbridge/core"
)

const (
	defaultPath         = "/webhook"
	defaultMaxBodyBytes = 1 << 20 // 1 MiB
	defaultBufferSize   = 64
	defaultAckTimeout   = 30 * time.Second
	defaultSinkTimeout  = 10 * time.Second
	keyHeader           = "X-Msgbridge-Key"
	idHeader            = "X-Msgbridge-Id"
)

// SourceConfig configures an HTTP webhook Source.
type SourceConfig struct {
	Addr         string        `json:"addr"`
	Path         string        `json:"path,omitempty"`
	MaxBodyBytes int64         `json:"max_body_bytes,omitempty"`
	BufferSize   int           `json:"buffer_size,omitempty"`
	AckTimeout   core.Duration `json:"ack_timeout,omitempty"`
}

// SinkConfig configures an HTTP webhook Sink.
type SinkConfig struct {
	URL     string            `json:"url"`
	Method  string            `json:"method,omitempty"`
	Timeout core.Duration     `json:"timeout,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
}

func parseSourceConfig(raw json.RawMessage) (SourceConfig, error) {
	var cfg SourceConfig
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return SourceConfig{}, fmt.Errorf("http source config: %w", err)
		}
	}
	if cfg.Addr == "" {
		return SourceConfig{}, fmt.Errorf("http source config: addr is required")
	}
	if cfg.Path == "" {
		cfg.Path = defaultPath
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = defaultMaxBodyBytes
	}
	if cfg.BufferSize <= 0 {
		cfg.BufferSize = defaultBufferSize
	}
	if cfg.AckTimeout <= 0 {
		cfg.AckTimeout = core.Duration(defaultAckTimeout)
	}
	return cfg, nil
}

func parseSinkConfig(raw json.RawMessage) (SinkConfig, error) {
	var cfg SinkConfig
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return SinkConfig{}, fmt.Errorf("http sink config: %w", err)
		}
	}
	if cfg.URL == "" {
		return SinkConfig{}, fmt.Errorf("http sink config: url is required")
	}
	if cfg.Method == "" {
		cfg.Method = http.MethodPost
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = core.Duration(defaultSinkTimeout)
	}
	return cfg, nil
}

// Source accepts HTTP POST webhooks and waits for downstream Ack before replying.
type Source struct {
	server     *http.Server
	msgs       chan core.Message
	ackTimeout time.Duration
	maxBody    int64
	seq        atomic.Int64
	closeOnce  sync.Once
	closed     chan struct{}
}

// NewSource creates and starts an HTTP webhook Source.
func NewSource(raw json.RawMessage) (core.Source, error) {
	cfg, err := parseSourceConfig(raw)
	if err != nil {
		return nil, err
	}

	s := &Source{
		msgs:       make(chan core.Message, cfg.BufferSize),
		ackTimeout: cfg.AckTimeout.Duration(),
		maxBody:    cfg.MaxBodyBytes,
		closed:     make(chan struct{}),
	}

	mux := http.NewServeMux()
	mux.HandleFunc(cfg.Path, s.handleWebhook)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})

	s.server = &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		_ = s.server.ListenAndServe()
	}()
	return s, nil
}

func (s *Source) handleWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.maxBody))
	if err != nil {
		http.Error(w, "invalid or oversized request body", http.StatusBadRequest)
		return
	}

	ackCh := make(chan error, 1)
	var once sync.Once
	msg := core.NewMessage("http:"+r.URL.Path, body, func(err error) {
		once.Do(func() { ackCh <- err })
	})
	msg.ID = r.Header.Get(idHeader)
	if msg.ID == "" {
		msg.ID = fmt.Sprintf("http-%d", s.seq.Add(1))
	}
	msg.Key = r.Header.Get(keyHeader)
	for k, vals := range r.Header {
		lk := strings.ToLower(k)
		if lk == strings.ToLower(idHeader) || lk == strings.ToLower(keyHeader) || len(vals) == 0 {
			continue
		}
		if lk == "content-type" || strings.HasPrefix(lk, "x-") || lk == "traceparent" {
			msg.Headers[lk] = vals[0]
		}
	}

	select {
	case s.msgs <- msg:
	case <-r.Context().Done():
		http.Error(w, "client canceled", http.StatusRequestTimeout)
		return
	case <-s.closed:
		http.Error(w, "shutting down", http.StatusServiceUnavailable)
		return
	}

	timer := time.NewTimer(s.ackTimeout)
	defer timer.Stop()
	select {
	case ackErr := <-ackCh:
		if ackErr != nil {
			http.Error(w, "downstream processing failed", http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	case <-timer.C:
		http.Error(w, "processing timed out", http.StatusGatewayTimeout)
	case <-r.Context().Done():
	}
}

func (s *Source) Read(ctx context.Context) (core.Message, error) {
	select {
	case msg := <-s.msgs:
		return msg, nil
	case <-ctx.Done():
		return core.Message{}, ctx.Err()
	case <-s.closed:
		return core.Message{}, io.EOF
	}
}

func (s *Source) Close() error {
	var err error
	s.closeOnce.Do(func() {
		close(s.closed)
		if s.server != nil {
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err = s.server.Shutdown(shutCtx)
		}
	})
	return err
}

// Sink sends core.Message payloads to an HTTP endpoint.
type Sink struct {
	client  *http.Client
	url     string
	method  string
	headers map[string]string
}

// NewSink creates an HTTP webhook Sink from raw JSON config.
func NewSink(raw json.RawMessage) (core.Sink, error) {
	cfg, err := parseSinkConfig(raw)
	if err != nil {
		return nil, err
	}
	return &Sink{
		client:  &http.Client{Timeout: cfg.Timeout.Duration()},
		url:     cfg.URL,
		method:  cfg.Method,
		headers: cfg.Headers,
	}, nil
}

func (s *Sink) Write(ctx context.Context, msg core.Message) error {
	req, err := http.NewRequestWithContext(ctx, s.method, s.url, bytes.NewReader(msg.Payload))
	if err != nil {
		return fmt.Errorf("http sink request: %w", err)
	}
	for k, v := range msg.Headers {
		req.Header.Set(k, v)
	}
	for k, v := range s.headers {
		req.Header.Set(k, v)
	}
	if msg.ID != "" {
		req.Header.Set(idHeader, msg.ID)
	}
	if msg.Key != "" {
		req.Header.Set(keyHeader, msg.Key)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("http sink send to %q: %w", s.url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("http sink %q returned status %d", s.url, resp.StatusCode)
	}
	return nil
}

func (s *Sink) Close() error {
	return nil
}
