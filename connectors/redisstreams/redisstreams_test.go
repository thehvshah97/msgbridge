package redisstreams

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/thehvshah97/msgbridge/core"
)

type fakeRedisClient struct {
	acked     []string
	added     []*redis.XAddArgs
	addErr    map[int]error
	pipeCalls int
}

type fakePipeliner struct {
	redis.Pipeliner
	parent *fakeRedisClient
	cmds   []*redis.StringCmd
}

func (p *fakePipeliner) XAdd(_ context.Context, a *redis.XAddArgs) *redis.StringCmd {
	idx := len(p.parent.added)
	p.parent.added = append(p.parent.added, a)
	cmd := redis.NewStringCmd(context.Background())
	if p.parent.addErr != nil {
		if err, ok := p.parent.addErr[idx]; ok {
			cmd.SetErr(err)
		}
	}
	if cmd.Err() == nil {
		cmd.SetVal("1-0")
	}
	p.cmds = append(p.cmds, cmd)
	return cmd
}

func (p *fakePipeliner) Exec(_ context.Context) ([]redis.Cmder, error) {
	p.parent.pipeCalls++
	out := make([]redis.Cmder, len(p.cmds))
	for i, c := range p.cmds {
		out[i] = c
	}
	return out, nil
}

func (f *fakeRedisClient) Pipeline() redis.Pipeliner {
	return &fakePipeliner{parent: f}
}

func (f *fakeRedisClient) XGroupCreateMkStream(_ context.Context, _, _, _ string) *redis.StatusCmd {
	return redis.NewStatusCmd(context.Background())
}
func (f *fakeRedisClient) XReadGroup(_ context.Context, _ *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
	return redis.NewXStreamSliceCmd(context.Background())
}
func (f *fakeRedisClient) XRead(_ context.Context, _ *redis.XReadArgs) *redis.XStreamSliceCmd {
	return redis.NewXStreamSliceCmd(context.Background())
}
func (f *fakeRedisClient) XAck(_ context.Context, _, _ string, ids ...string) *redis.IntCmd {
	f.acked = append(f.acked, ids...)
	return redis.NewIntResult(int64(len(ids)), nil)
}
func (f *fakeRedisClient) XAdd(_ context.Context, a *redis.XAddArgs) *redis.StringCmd {
	idx := len(f.added)
	f.added = append(f.added, a)
	if f.addErr != nil {
		if err, ok := f.addErr[idx]; ok {
			cmd := redis.NewStringCmd(context.Background())
			cmd.SetErr(err)
			return cmd
		}
	}
	return redis.NewStringResult("1-0", nil)
}
func (f *fakeRedisClient) Close() error { return nil }

func TestParseConfigs(t *testing.T) {
	if _, err := parseSourceConfig(json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected error when stream is missing")
	}
	cfg, err := parseSourceConfig(json.RawMessage(`{"stream":"orders","group":"g1"}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Addr != defaultAddr || cfg.StartID != ">" || cfg.Consumer != defaultConsumer {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if _, err := parseSinkConfig(json.RawMessage(`{"stream":"orders","max_len":-1}`)); err == nil {
		t.Fatal("expected error for negative max_len")
	}
}

func TestSourceMessageAndAckOnlyOnSuccess(t *testing.T) {
	fc := &fakeRedisClient{}
	src := &Source{client: fc, stream: "orders", group: "g1"}

	ts := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	msg := src.xmessageToMessage(redis.XMessage{
		ID: "1700000000-0",
		Values: map[string]any{
			"payload":   `{"order":1}`,
			"key":       "cust-1",
			"timestamp": ts.Format(time.RFC3339Nano),
			"headers":   `{"route":"billing"}`,
		},
	})

	if msg.ID != "1700000000-0" || msg.Key != "cust-1" || string(msg.Payload) != `{"order":1}` {
		t.Fatalf("unexpected message: %+v", msg)
	}
	if msg.Headers["route"] != "billing" {
		t.Fatalf("missing header: %v", msg.Headers)
	}
	if !msg.Timestamp.Equal(ts) {
		t.Fatalf("got ts %v, want %v", msg.Timestamp, ts)
	}

	msg.Complete(errors.New("boom"))
	if len(fc.acked) != 0 {
		t.Fatalf("expected 0 acks on failure, got %v", fc.acked)
	}
	msg.Complete(nil)
	if len(fc.acked) != 1 || fc.acked[0] != "1700000000-0" {
		t.Fatalf("expected entry acked on nil, got %v", fc.acked)
	}
}

func TestSinkWriteAndWriteBatch(t *testing.T) {
	wantErr := errors.New("write failed")
	fc := &fakeRedisClient{addErr: map[int]error{1: wantErr}}
	sink := &Sink{client: fc, stream: "orders", maxLen: 1000}

	m0 := core.NewMessage("test", []byte("one"), nil)
	m0.Key = "k0"
	m0.Headers["env"] = "prod"
	m1 := core.NewMessage("test", []byte("two"), nil)

	err := sink.WriteBatch(context.Background(), []core.Message{m0, m1})
	var be *core.BatchError
	if !errors.As(err, &be) || len(be.Errors) != 1 || !errors.Is(be.Errors[1], wantErr) {
		t.Fatalf("expected BatchError for index 1, got %v", err)
	}
	if len(fc.added) != 2 || !fc.added[0].Approx || fc.added[0].MaxLen != 1000 {
		t.Fatalf("unexpected XAddArgs: %+v", fc.added)
	}
	if fc.pipeCalls != 1 {
		t.Fatalf("expected single pipelined Exec call, got %d", fc.pipeCalls)
	}
}
