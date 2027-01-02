package configloader

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestParseYAMLAndLoad(t *testing.T) {
	yamlContent := `
name: yaml-pipeline
source:
  type: stdin
transforms:
  - type: json_remap
    config:
      fields:
        order_id: id
      key: id
sinks:
  - name: out
    type: stdout
    when:
      route: billing
    config:
      format: json
retry:
  max_attempts: 3
  initial_delay: 250ms
  max_delay: 5s
batch:
  size: 10
  flush_interval: 100ms
concurrency: 2
`
	dir := t.TempDir()
	path := filepath.Join(dir, "pipeline.yaml")
	if err := os.WriteFile(path, []byte(yamlContent), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Name != "yaml-pipeline" || cfg.Source.Type != "stdin" || len(cfg.Sinks) != 1 {
		t.Fatalf("unexpected config: %+v", cfg)
	}
	if cfg.Sinks[0].When["route"] != "billing" {
		t.Fatalf("unexpected when rule: %v", cfg.Sinks[0].When)
	}
	if cfg.Retry.MaxAttempts != 3 || cfg.Retry.InitialDelay.Duration() != 250*time.Millisecond {
		t.Fatalf("unexpected retry: %+v", cfg.Retry)
	}
	if cfg.Batch.Size != 10 || cfg.Batch.FlushInterval.Duration() != 100*time.Millisecond {
		t.Fatalf("unexpected batch: %+v", cfg.Batch)
	}
	if cfg.Concurrency != 2 {
		t.Fatalf("unexpected concurrency: %d", cfg.Concurrency)
	}
}

func TestLoadJSONFallback(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pipeline.json")
	if err := os.WriteFile(path, []byte(`{"name":"j","source":{"type":"stdin"},"sink":{"type":"stdout"}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil || cfg.Name != "j" {
		t.Fatalf("unexpected result: cfg=%+v err=%v", cfg, err)
	}
}

func TestParseYAMLInvalid(t *testing.T) {
	if _, err := ParseYAML([]byte("source: [unclosed")); err == nil {
		t.Fatal("expected parse error for invalid yaml")
	}
	if _, err := ParseYAML([]byte("name: missing-sink\nsource:\n  type: stdin\n")); err == nil {
		t.Fatal("expected validation error when sink is missing")
	}
}

func TestExpandEnvAndLoadMulti(t *testing.T) {
	t.Setenv("TEST_BROKER", "kafka:9092")
	got := string(ExpandEnv([]byte(`brokers: ${TEST_BROKER}, fallback: ${UNSET_VAR:-default-val}, lit: $$10`)))
	want := `brokers: kafka:9092, fallback: default-val, lit: $10`
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}

	dir := t.TempDir()
	multiPath := filepath.Join(dir, "multi.yaml")
	multiYAML := `
pipelines:
  - name: p1
    source: { type: stdin }
    sink: { type: stdout }
  - name: p2
    source: { type: stdin }
    sink: { type: stdout }
`
	if err := os.WriteFile(multiPath, []byte(multiYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	cfgs, err := LoadMulti(multiPath)
	if err != nil || len(cfgs) != 2 || cfgs[0].Name != "p1" || cfgs[1].Name != "p2" {
		t.Fatalf("unexpected multi configs: %+v err=%v", cfgs, err)
	}
}
