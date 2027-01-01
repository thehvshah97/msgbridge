package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/thehvshah97/msgbridge/core"
)

type fakeAcknowledger struct {
	acked   int
	nacked  int
	requeue bool
}

func (f *fakeAcknowledger) Ack(_ uint64, _ bool) error {
	f.acked++
	return nil
}
func (f *fakeAcknowledger) Nack(_ uint64, _ bool, requeue bool) error {
	f.nacked++
	f.requeue = requeue
	return nil
}
func (f *fakeAcknowledger) Reject(_ uint64, _ bool) error { return nil }

type fakePublisher struct {
	exchange string
	key      string
	pub      amqp.Publishing
}

func (f *fakePublisher) PublishWithContext(_ context.Context, exchange, key string, _, _ bool, msg amqp.Publishing) error {
	f.exchange = exchange
	f.key = key
	f.pub = msg
	return nil
}
func (f *fakePublisher) Close() error { return nil }

func TestParseConfigs(t *testing.T) {
	if _, err := parseSourceConfig(json.RawMessage(`{"queue":"orders"}`)); err == nil {
		t.Fatal("expected error when url is missing")
	}
	cfg, err := parseSourceConfig(json.RawMessage(`{"url":"amqp://localhost","queue":"orders"}`))
	if err != nil || cfg.Prefetch != defaultPrefetch {
		t.Fatalf("unexpected source cfg: %+v err=%v", cfg, err)
	}
	if _, err := parseSinkConfig(json.RawMessage(`{"url":"amqp://localhost"}`)); err == nil {
		t.Fatal("expected error when routing_key is missing")
	}
}

func TestDeliveryToMessageAndAckNack(t *testing.T) {
	ack := &fakeAcknowledger{}
	ts := time.Date(2027, 1, 2, 1, 2, 3, 0, time.UTC)
	d := amqp.Delivery{
		Acknowledger: ack,
		MessageId:    "rmq-1",
		Timestamp:    ts,
		Headers:      amqp.Table{keyHeader: "cust-7", "trace": "abc"},
		Body:         []byte(`{"ok":true}`),
	}

	msg := deliveryToMessage("orders", d)
	if msg.ID != "rmq-1" || msg.Key != "cust-7" || msg.Headers["trace"] != "abc" || !msg.Timestamp.Equal(ts) {
		t.Fatalf("unexpected message: %+v", msg)
	}

	msg.Complete(errors.New("down"))
	if ack.nacked != 1 || !ack.requeue || ack.acked != 0 {
		t.Fatalf("expected nack with requeue=true, got %+v", ack)
	}
	msg.Complete(nil)
	if ack.acked != 1 {
		t.Fatalf("expected ack on nil, got %+v", ack)
	}
}

func TestSinkWritePreservesMetadata(t *testing.T) {
	fp := &fakePublisher{}
	sink := &Sink{ch: fp, exchange: "events", routingKey: "orders", persistent: true}

	msg := core.NewMessage("test", []byte("hello"), nil)
	msg.ID = "id-1"
	msg.Key = "k-1"
	msg.Headers["route"] = "billing"

	if err := sink.Write(context.Background(), msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if fp.exchange != "events" || fp.key != "orders" || fp.pub.DeliveryMode != amqp.Persistent {
		t.Fatalf("unexpected publish target/mode: exchange=%q key=%q mode=%d", fp.exchange, fp.key, fp.pub.DeliveryMode)
	}
	if fp.pub.Headers[keyHeader] != "k-1" || fp.pub.Headers["route"] != "billing" {
		t.Fatalf("unexpected publish headers: %v", fp.pub.Headers)
	}
}
