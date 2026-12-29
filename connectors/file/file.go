package file

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/thehvshah97/msgbridge/core"
)

// Config configures either a file Source or file Sink.
type Config struct {
	Path string `json:"path"`
	// Format is "raw" (line-per-message) or "json" (JSONL core.Message envelope).
	Format string `json:"format"`
}

func parseConfig(raw json.RawMessage, defaultFormat string) (Config, error) {
	var cfg Config
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return Config{}, fmt.Errorf("file config: %w", err)
		}
	}
	if cfg.Path == "" {
		return Config{}, fmt.Errorf("file config: path is required")
	}
	if cfg.Format == "" {
		cfg.Format = defaultFormat
	}
	if cfg.Format != "raw" && cfg.Format != "json" {
		return Config{}, fmt.Errorf("file config: unsupported format %q (use \"raw\" or \"json\")", cfg.Format)
	}
	return cfg, nil
}

// Source reads messages line-by-line from a file.
type Source struct {
	file    *os.File
	scanner *bufio.Scanner
	path    string
	format  string
	seq     int64
}

// NewSource opens a file for reading as a Message stream.
func NewSource(raw json.RawMessage) (core.Source, error) {
	cfg, err := parseConfig(raw, "raw")
	if err != nil {
		return nil, err
	}
	f, err := os.Open(cfg.Path)
	if err != nil {
		return nil, fmt.Errorf("open source file %q: %w", cfg.Path, err)
	}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	return &Source{
		file:    f,
		scanner: scanner,
		path:    cfg.Path,
		format:  cfg.Format,
	}, nil
}

func (s *Source) Read(ctx context.Context) (core.Message, error) {
	if err := ctx.Err(); err != nil {
		return core.Message{}, err
	}
	if !s.scanner.Scan() {
		if err := s.scanner.Err(); err != nil {
			return core.Message{}, err
		}
		return core.Message{}, io.EOF
	}

	s.seq++
	line := append([]byte(nil), s.scanner.Bytes()...)
	if s.format == "json" {
		var msg core.Message
		if err := json.Unmarshal(line, &msg); err != nil {
			return core.Message{}, fmt.Errorf("parse JSON message line %d: %w", s.seq, err)
		}
		return msg, nil
	}

	msg := core.NewMessage("file:"+s.path, line, nil)
	msg.ID = fmt.Sprintf("file-%d", s.seq)
	return msg, nil
}

func (s *Source) Close() error {
	return s.file.Close()
}

// Sink appends messages line-by-line to a file (useful for local testing and DLQs).
// Safe for concurrent Write calls from multiple pipeline workers.
type Sink struct {
	mu     sync.Mutex
	file   *os.File
	format string
}

// NewSink opens (or creates) a file for appending Messages.
func NewSink(raw json.RawMessage) (core.Sink, error) {
	cfg, err := parseConfig(raw, "json")
	if err != nil {
		return nil, err
	}
	if dir := filepath.Dir(cfg.Path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create output dir %q: %w", dir, err)
		}
	}
	f, err := os.OpenFile(cfg.Path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open sink file %q: %w", cfg.Path, err)
	}
	return &Sink{file: f, format: cfg.Format}, nil
}

func (s *Sink) Write(_ context.Context, msg core.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.format == "json" {
		b, err := json.Marshal(msg)
		if err != nil {
			return fmt.Errorf("marshal message: %w", err)
		}
		_, err = fmt.Fprintf(s.file, "%s\n", b)
		return err
	}
	_, err := fmt.Fprintf(s.file, "%s\n", msg.Payload)
	return err
}

func (s *Sink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.file.Close()
}
