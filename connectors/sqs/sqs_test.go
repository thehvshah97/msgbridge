package sqs

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/thehvshah97/msgbridge/core"
)

type fakeSQSClient struct {
	sent      []*awssqs.SendMessageInput
	sentBatch []*awssqs.SendMessageBatchInput
	batchFn   func(params *awssqs.SendMessageBatchInput) (*awssqs.SendMessageBatchOutput, error)
	deleted   []*awssqs.DeleteMessageInput
	toRecv    []types.Message
}

func (f *fakeSQSClient) ReceiveMessage(_ context.Context, _ *awssqs.ReceiveMessageInput, _ ...func(*awssqs.Options)) (*awssqs.ReceiveMessageOutput, error) {
	out := &awssqs.ReceiveMessageOutput{Messages: f.toRecv}
	f.toRecv = nil
	return out, nil
}

func (f *fakeSQSClient) DeleteMessage(_ context.Context, params *awssqs.DeleteMessageInput, _ ...func(*awssqs.Options)) (*awssqs.DeleteMessageOutput, error) {
	f.deleted = append(f.deleted, params)
	return &awssqs.DeleteMessageOutput{}, nil
}

func (f *fakeSQSClient) SendMessage(_ context.Context, params *awssqs.SendMessageInput, _ ...func(*awssqs.Options)) (*awssqs.SendMessageOutput, error) {
	f.sent = append(f.sent, params)
	return &awssqs.SendMessageOutput{}, nil
}

func (f *fakeSQSClient) SendMessageBatch(_ context.Context, params *awssqs.SendMessageBatchInput, _ ...func(*awssqs.Options)) (*awssqs.SendMessageBatchOutput, error) {
	f.sentBatch = append(f.sentBatch, params)
	if f.batchFn != nil {
		return f.batchFn(params)
	}
	return &awssqs.SendMessageBatchOutput{}, nil
}

func TestParseConfigs(t *testing.T) {
	if _, err := parseSourceConfig(json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected error when queue_url is missing")
	}
	if _, err := parseSourceConfig(json.RawMessage(`{"queue_url":"http://x","wait_time_seconds":25}`)); err == nil {
		t.Fatal("expected error when wait_time_seconds > 20")
	}
	cfg, err := parseSourceConfig(json.RawMessage(`{"queue_url":"http://x"}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Region != defaultRegion || cfg.WaitTimeSeconds != defaultWaitSecs || cfg.MaxMessages != defaultMaxMsgs {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestSourceReadAndDeleteOnlyOnSuccess(t *testing.T) {
	sentAt := time.Date(2026, 12, 27, 11, 30, 0, 0, time.UTC)
	fc := &fakeSQSClient{
		toRecv: []types.Message{
			{
				MessageId:     aws.String("msg-1"),
				Body:          aws.String(`{"order":1}`),
				ReceiptHandle: aws.String("rcpt-1"),
				Attributes: map[string]string{
					"SentTimestamp": "1798371000000",
				},
				MessageAttributes: map[string]types.MessageAttributeValue{
					"trace-id": {DataType: aws.String("String"), StringValue: aws.String("xyz")},
				},
			},
		},
	}

	src := &Source{client: fc, queueURL: "http://localhost:4566/000000000000/orders"}
	msg, err := src.Read(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.ID != "msg-1" || string(msg.Payload) != `{"order":1}` {
		t.Fatalf("unexpected message: %+v", msg)
	}
	if msg.Headers["trace-id"] != "xyz" {
		t.Fatalf("missing trace-id header: %v", msg.Headers)
	}
	if !msg.Timestamp.Equal(sentAt) {
		t.Fatalf("got timestamp %v, want %v", msg.Timestamp, sentAt)
	}

	// Failure must NOT delete the message from SQS.
	msg.Complete(errors.New("downstream error"))
	if len(fc.deleted) != 0 {
		t.Fatalf("expected 0 deletes on failure, got %d", len(fc.deleted))
	}

	// Success deletes the message using its receipt handle.
	msg.Complete(nil)
	if len(fc.deleted) != 1 || aws.ToString(fc.deleted[0].ReceiptHandle) != "rcpt-1" {
		t.Fatalf("expected receipt rcpt-1 to be deleted, got %+v", fc.deleted)
	}
}

func TestSinkWriteStandardAndFIFO(t *testing.T) {
	fc := &fakeSQSClient{}
	sink := &Sink{
		client:   fc,
		queueURL: "http://localhost:4566/000000000000/orders.fifo",
		isFIFO:   true,
	}

	msg := core.NewMessage("kafka:orders", []byte(`{"id":7}`), nil)
	msg.ID = "orders-0-12"
	msg.Key = "customer-7"
	msg.Headers["source"] = "kafka"
	msg.Headers["empty"] = "" // should be skipped

	if err := sink.Write(context.Background(), msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(fc.sent) != 1 {
		t.Fatalf("got %d sent messages, want 1", len(fc.sent))
	}
	in := fc.sent[0]
	if aws.ToString(in.MessageBody) != `{"id":7}` {
		t.Fatalf("unexpected body: %q", aws.ToString(in.MessageBody))
	}
	if aws.ToString(in.MessageGroupId) != "customer-7" {
		t.Fatalf("unexpected group id: %q", aws.ToString(in.MessageGroupId))
	}
	if aws.ToString(in.MessageDeduplicationId) != "orders-0-12" {
		t.Fatalf("unexpected dedup id: %q", aws.ToString(in.MessageDeduplicationId))
	}
	if len(in.MessageAttributes) != 1 || aws.ToString(in.MessageAttributes["source"].StringValue) != "kafka" {
		t.Fatalf("unexpected message attributes: %+v", in.MessageAttributes)
	}
}

func TestSinkWriteBatchChunksAndReportsPartialFailures(t *testing.T) {
	fc := &fakeSQSClient{
		batchFn: func(params *awssqs.SendMessageBatchInput) (*awssqs.SendMessageBatchOutput, error) {
			out := &awssqs.SendMessageBatchOutput{}
			for _, e := range params.Entries {
				if aws.ToString(e.Id) == "2" || aws.ToString(e.Id) == "11" {
					out.Failed = append(out.Failed, types.BatchResultErrorEntry{
						Id:      e.Id,
						Code:    aws.String("InternalError"),
						Message: aws.String("retry me"),
					})
				} else {
					out.Successful = append(out.Successful, types.SendMessageBatchResultEntry{Id: e.Id})
				}
			}
			return out, nil
		},
	}
	sink := &Sink{
		client:   fc,
		queueURL: "http://localhost:4566/000000000000/orders",
	}

	msgs := make([]core.Message, 12)
	for i := range msgs {
		msgs[i] = core.NewMessage("test", []byte(`{"n":1}`), nil)
	}

	err := sink.WriteBatch(context.Background(), msgs)
	if len(fc.sentBatch) != 2 {
		t.Fatalf("expected 2 SendMessageBatch calls (10+2), got %d", len(fc.sentBatch))
	}
	if len(fc.sentBatch[0].Entries) != 10 || len(fc.sentBatch[1].Entries) != 2 {
		t.Fatalf("unexpected chunk sizes: %d, %d", len(fc.sentBatch[0].Entries), len(fc.sentBatch[1].Entries))
	}

	var be *core.BatchError
	if !errors.As(err, &be) {
		t.Fatalf("expected *core.BatchError, got %T (%v)", err, err)
	}
	if len(be.Errors) != 2 || be.Errors[2] == nil || be.Errors[11] == nil {
		t.Fatalf("expected failures for indices 2 and 11, got %v", be.Errors)
	}
}

func TestSinkWriteBatchFIFOMissingGroupIDOnlyFailsBadEntry(t *testing.T) {
	fc := &fakeSQSClient{}
	sink := &Sink{
		client:   fc,
		queueURL: "http://localhost:4566/000000000000/orders.fifo",
		isFIFO:   true,
	}

	good := core.NewMessage("test", []byte("ok"), nil)
	good.ID = "id-1"
	good.Key = "grp-1"
	bad := core.NewMessage("test", []byte("no-group"), nil)

	err := sink.WriteBatch(context.Background(), []core.Message{good, bad})
	if len(fc.sentBatch) != 1 || len(fc.sentBatch[0].Entries) != 1 {
		t.Fatalf("expected 1 valid entry sent, got %+v", fc.sentBatch)
	}
	var be *core.BatchError
	if !errors.As(err, &be) || len(be.Errors) != 1 || be.Errors[1] == nil {
		t.Fatalf("expected *core.BatchError for index 1, got %v", err)
	}
}

func TestSinkWriteBatchSplitsByByteLimit(t *testing.T) {
	fc := &fakeSQSClient{}
	sink := &Sink{
		client:   fc,
		queueURL: "http://localhost:4566/000000000000/orders",
	}

	bigPayload := make([]byte, 100*1024) // 100 KiB each -> 2 fit in 256 KiB, 3rd splits into next batch
	msgs := []core.Message{
		core.NewMessage("test", bigPayload, nil),
		core.NewMessage("test", bigPayload, nil),
		core.NewMessage("test", bigPayload, nil),
	}

	if err := sink.WriteBatch(context.Background(), msgs); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(fc.sentBatch) != 2 {
		t.Fatalf("expected 2 batches due to 256 KiB limit, got %d", len(fc.sentBatch))
	}
	if len(fc.sentBatch[0].Entries) != 2 || len(fc.sentBatch[1].Entries) != 1 {
		t.Fatalf("unexpected batch sizes: %d and %d", len(fc.sentBatch[0].Entries), len(fc.sentBatch[1].Entries))
	}
}
