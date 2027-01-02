package natsconn

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/thehvshah97/msgbridge/core"
)

type fakeSub struct {
	msg *nats.Msg
	err error
}

func (f *fakeSub) NextMsgWithContext(_ context.Context) (*nats.Msg, error) {
	return f.msg, f.err
}
func (f *fakeSub) Unsubscribe() error { return nil }

type fakePub struct {
	sent    []*nats.Msg
	flushed bool
	closed  bool
}

func (f *fakePub) PublishMsg(m *nats.Msg) error {
	f.sent = append(f.sent, m)
	return nil
}
func (f *fakePub) Flush() error {
	f.flushed = true
	return nil
}
func (f *fakePub) Close() { f.closed = true }

func TestParseConfigs(t *testing.T) {
	if _, err := parseSourceConfig(json.RawMessage(`{"subject":"orders"}`)); err == nil {
		t.Fatal("expected error when url is missing")
	}
	if _, err := parseSinkConfig(json.RawMessage(`{"url":"nats://localhost:4222"}`)); err == nil {
		t.Fatal("expected error when subject is missing")
	}
}

func TestSourceReadAndSinkWrite(t *testing.T) {
	hdr := nats.Header{}
	hdr.Set(keyHeader, "cust-9")
	hdr.Set(idHeader, "msg-9")
	hdr.Set("route", "billing")

	src := &Source{
		sub:     &fakeSub{msg: &nats.Msg{Subject: "orders", Header: hdr, Data: []byte(`{"id":9}`)}},
		subject: "orders",
	}
	msg, err := src.Read(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.ID != "msg-9" || msg.Key != "cust-9" || msg.Source != "nats:orders" || msg.Headers["route"] != "billing" {
		t.Fatalf("unexpected message: %+v", msg)
	}

	fp := &fakePub{}
	sink := &Sink{conn: fp, subject: "orders.out"}
	if err := sink.Write(context.Background(), msg); err != nil {
		t.Fatalf("unexpected write error: %v", err)
	}
	if len(fp.sent) != 1 || fp.sent[0].Subject != "orders.out" || fp.sent[0].Header.Get(keyHeader) != "cust-9" {
		t.Fatalf("unexpected published msg: %+v", fp.sent)
	}
	if err := sink.Close(); err != nil || !fp.flushed || !fp.closed {
		t.Fatalf("expected flush and close, got flushed=%v closed=%v err=%v", fp.flushed, fp.closed, err)
	}
}

type fakeJSPub struct {
	sent []*nats.Msg
}

func (f *fakeJSPub) PublishMsg(m *nats.Msg, _ ...nats.PubOpt) (*nats.PubAck, error) {
	f.sent = append(f.sent, m)
	return &nats.PubAck{Stream: "ORDERS", Sequence: 1}, nil
}

func TestJetStreamSinkWrite(t *testing.T) {
	js := &fakeJSPub{}
	sink := &Sink{js: js, subject: "orders.paid"}
	msg := core.NewMessage("test", []byte(`{"id":1}`), nil)
	msg.ID = "j1"
	msg.Key = "k1"

	if err := sink.Write(context.Background(), msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(js.sent) != 1 || js.sent[0].Subject != "orders.paid" || js.sent[0].Header.Get(idHeader) != "j1" {
		t.Fatalf("unexpected JetStream publish: %+v", js.sent)
	}
}
