package file

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thehvshah97/msgbridge/core"
)

func TestParseConfigValidation(t *testing.T) {
	if _, err := parseConfig(json.RawMessage(`{}`), "raw"); err == nil {
		t.Fatal("expected error when path is missing")
	}
	if _, err := parseConfig(json.RawMessage(`{"path":"x","format":"xml"}`), "raw"); err == nil {
		t.Fatal("expected error for unsupported format")
	}
	cfg, err := parseConfig(json.RawMessage(`{"path":"x"}`), "json")
	if err != nil || cfg.Format != "json" {
		t.Fatalf("unexpected config: %+v err=%v", cfg, err)
	}
}

func TestSinkAndSourceRoundTripJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "msgs.jsonl")
	rawCfg, _ := json.Marshal(Config{Path: path, Format: "json"})

	sink, err := NewSink(rawCfg)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m := core.NewMessage("test", []byte(`{"n":1}`), nil)
			m.ID = "id-" + string(rune('a'+i))
			if err := sink.Write(context.Background(), m); err != nil {
				t.Errorf("concurrent write failed: %v", err)
			}
		}()
	}
	wg.Wait()
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}

	src, err := NewSource(rawCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = src.Close() }()

	count := 0
	for {
		m, err := src.Read(context.Background())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("unexpected read error: %v", err)
		}
		if string(m.Payload) != `{"n":1}` {
			t.Fatalf("unexpected payload: %s", m.Payload)
		}
		count++
	}
	if count != 5 {
		t.Fatalf("got %d messages, want 5", count)
	}
}

func TestSinkAndSourceRaw(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lines.txt")
	rawCfg, _ := json.Marshal(Config{Path: path, Format: "raw"})

	sink, err := NewSink(rawCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Write(context.Background(), core.NewMessage("test", []byte("alpha"), nil)); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}

	src, err := NewSource(rawCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = src.Close() }()

	m, err := src.Read(context.Background())
	if err != nil || string(m.Payload) != "alpha" || m.ID != "file-1" {
		t.Fatalf("unexpected msg=%+v err=%v", m, err)
	}
}
