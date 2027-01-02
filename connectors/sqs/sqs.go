package sqs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/thehvshah97/msgbridge/core"
)

const (
	defaultRegion    = "us-east-1"
	deleteTimeout    = 5 * time.Second
	maxSQSAttrs      = 10
	maxSQSBatchSize  = 10
	maxSQSBatchBytes = 256 * 1024 // 256 KiB SQS standard batch payload limit
	defaultWaitSecs  = 10
	defaultMaxMsgs   = 10
)

// SourceConfig configures an AWS SQS (or LocalStack) Source.
type SourceConfig struct {
	QueueURL          string `json:"queue_url"`
	Region            string `json:"region,omitempty"`
	Endpoint          string `json:"endpoint,omitempty"` // e.g. "http://localhost:4566" for LocalStack
	WaitTimeSeconds   int32  `json:"wait_time_seconds,omitempty"`
	MaxMessages       int32  `json:"max_messages,omitempty"`
	VisibilityTimeout int32  `json:"visibility_timeout,omitempty"`
}

// SinkConfig configures an AWS SQS (or LocalStack) Sink.
type SinkConfig struct {
	QueueURL       string `json:"queue_url"`
	Region         string `json:"region,omitempty"`
	Endpoint       string `json:"endpoint,omitempty"` // e.g. "http://localhost:4566" for LocalStack
	MessageGroupID string `json:"message_group_id,omitempty"`
}

// clientAPI captures the subset of *awssqs.Client used by Source and Sink.
// Keeping this interface small lets us unit-test with a fake client (no Docker/AWS needed).
type clientAPI interface {
	ReceiveMessage(ctx context.Context, params *awssqs.ReceiveMessageInput, optFns ...func(*awssqs.Options)) (*awssqs.ReceiveMessageOutput, error)
	DeleteMessage(ctx context.Context, params *awssqs.DeleteMessageInput, optFns ...func(*awssqs.Options)) (*awssqs.DeleteMessageOutput, error)
	SendMessage(ctx context.Context, params *awssqs.SendMessageInput, optFns ...func(*awssqs.Options)) (*awssqs.SendMessageOutput, error)
	SendMessageBatch(ctx context.Context, params *awssqs.SendMessageBatchInput, optFns ...func(*awssqs.Options)) (*awssqs.SendMessageBatchOutput, error)
}

func parseSourceConfig(raw json.RawMessage) (SourceConfig, error) {
	var cfg SourceConfig
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return SourceConfig{}, fmt.Errorf("sqs source config: %w", err)
		}
	}
	if cfg.QueueURL == "" {
		return SourceConfig{}, fmt.Errorf("sqs source config: queue_url is required")
	}
	if cfg.Region == "" {
		cfg.Region = defaultRegion
	}
	if cfg.WaitTimeSeconds == 0 {
		cfg.WaitTimeSeconds = defaultWaitSecs
	}
	if cfg.WaitTimeSeconds < 0 || cfg.WaitTimeSeconds > 20 {
		return SourceConfig{}, fmt.Errorf("sqs source config: wait_time_seconds must be between 0 and 20")
	}
	if cfg.MaxMessages == 0 {
		cfg.MaxMessages = defaultMaxMsgs
	}
	if cfg.MaxMessages < 1 || cfg.MaxMessages > 10 {
		return SourceConfig{}, fmt.Errorf("sqs source config: max_messages must be between 1 and 10")
	}
	return cfg, nil
}

func parseSinkConfig(raw json.RawMessage) (SinkConfig, error) {
	var cfg SinkConfig
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return SinkConfig{}, fmt.Errorf("sqs sink config: %w", err)
		}
	}
	if cfg.QueueURL == "" {
		return SinkConfig{}, fmt.Errorf("sqs sink config: queue_url is required")
	}
	if cfg.Region == "" {
		cfg.Region = defaultRegion
	}
	return cfg, nil
}

func newAWSClient(ctx context.Context, region, endpoint string) (*awssqs.Client, error) {
	opts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(region),
	}
	// When targeting a local emulator like LocalStack, use static dummy credentials
	// so no AWS account or ~/.aws/credentials file is required.
	if endpoint != "" {
		opts = append(opts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider("test", "test", ""),
		))
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}

	var sqsOpts []func(*awssqs.Options)
	if endpoint != "" {
		sqsOpts = append(sqsOpts, func(o *awssqs.Options) {
			o.BaseEndpoint = aws.String(endpoint)
		})
	}
	return awssqs.NewFromConfig(awsCfg, sqsOpts...), nil
}

// Source long-polls an SQS queue and deletes each message only when Ack(nil) is called.
type Source struct {
	client            clientAPI
	queueURL          string
	waitTimeSeconds   int32
	maxMessages       int32
	visibilityTimeout int32
	buf               []types.Message
}

// NewSource creates an SQS Source from raw JSON config.
func NewSource(raw json.RawMessage) (core.Source, error) {
	cfg, err := parseSourceConfig(raw)
	if err != nil {
		return nil, err
	}

	cl, err := newAWSClient(context.Background(), cfg.Region, cfg.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("sqs source client: %w", err)
	}

	return &Source{
		client:            cl,
		queueURL:          cfg.QueueURL,
		waitTimeSeconds:   cfg.WaitTimeSeconds,
		maxMessages:       cfg.MaxMessages,
		visibilityTimeout: cfg.VisibilityTimeout,
	}, nil
}

func (s *Source) Read(ctx context.Context) (core.Message, error) {
	for len(s.buf) == 0 {
		if err := ctx.Err(); err != nil {
			return core.Message{}, err
		}

		input := &awssqs.ReceiveMessageInput{
			QueueUrl:                    aws.String(s.queueURL),
			MaxNumberOfMessages:         s.maxMessages,
			WaitTimeSeconds:             s.waitTimeSeconds,
			MessageAttributeNames:       []string{"All"},
			MessageSystemAttributeNames: []types.MessageSystemAttributeName{types.MessageSystemAttributeNameSentTimestamp},
		}
		if s.visibilityTimeout > 0 {
			input.VisibilityTimeout = s.visibilityTimeout
		}

		resp, err := s.client.ReceiveMessage(ctx, input)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
				return core.Message{}, ctx.Err()
			}
			return core.Message{}, fmt.Errorf("sqs receive from %q: %w", s.queueURL, err)
		}

		s.buf = resp.Messages
	}

	rawMsg := s.buf[0]
	s.buf = s.buf[1:]
	return s.sqsToMessage(rawMsg), nil
}

func (s *Source) sqsToMessage(raw types.Message) core.Message {
	payload := []byte(aws.ToString(raw.Body))
	receiptHandle := aws.ToString(raw.ReceiptHandle)

	var ack core.AckFunc
	if receiptHandle != "" {
		ack = func(err error) {
			// Skip deleting on failure so SQS makes the message visible again after VisibilityTimeout.
			if err != nil {
				return
			}
			// Use a fresh timeout context so a message already delivered to the Sink
			// is still deleted even if the pipeline is shutting down.
			delCtx, cancel := context.WithTimeout(context.Background(), deleteTimeout)
			defer cancel()
			_, delErr := s.client.DeleteMessage(delCtx, &awssqs.DeleteMessageInput{
				QueueUrl:      aws.String(s.queueURL),
				ReceiptHandle: aws.String(receiptHandle),
			})
			if delErr != nil {
				slog.Error("sqs delete message failed",
					"queue_url", s.queueURL,
					"message_id", aws.ToString(raw.MessageId),
					"err", delErr,
				)
			}
		}
	}

	msg := core.NewMessage("sqs:"+s.queueURL, payload, ack)
	msg.ID = aws.ToString(raw.MessageId)
	if groupID, ok := raw.Attributes["MessageGroupId"]; ok {
		msg.Key = groupID
	}
	if tsStr, ok := raw.Attributes["SentTimestamp"]; ok {
		if ms, err := strconv.ParseInt(tsStr, 10, 64); err == nil {
			msg.Timestamp = time.UnixMilli(ms).UTC()
		}
	}
	for k, attr := range raw.MessageAttributes {
		if attr.StringValue != nil {
			msg.Headers[k] = *attr.StringValue
		}
	}
	return msg
}

func (s *Source) Close() error {
	return nil
}

// Sink sends core.Message values to an SQS queue.
// It implements core.BatchSink using SQS SendMessageBatch (chunked at 10 messages).
type Sink struct {
	client         clientAPI
	queueURL       string
	messageGroupID string
	isFIFO         bool
}

var _ core.BatchSink = (*Sink)(nil)

// NewSink creates an SQS Sink from raw JSON config.
func NewSink(raw json.RawMessage) (core.Sink, error) {
	cfg, err := parseSinkConfig(raw)
	if err != nil {
		return nil, err
	}

	cl, err := newAWSClient(context.Background(), cfg.Region, cfg.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("sqs sink client: %w", err)
	}

	return &Sink{
		client:         cl,
		queueURL:       cfg.QueueURL,
		messageGroupID: cfg.MessageGroupID,
		isFIFO:         strings.HasSuffix(cfg.QueueURL, ".fifo"),
	}, nil
}

func (s *Sink) buildMessageAttributes(headers map[string]string) map[string]types.MessageAttributeValue {
	if len(headers) == 0 {
		return nil
	}
	attrs := make(map[string]types.MessageAttributeValue)
	for k, v := range headers {
		// SQS rejects empty string attribute values and caps attributes at 10 per message.
		if v == "" || len(attrs) >= maxSQSAttrs {
			continue
		}
		attrs[k] = types.MessageAttributeValue{
			DataType:    aws.String("String"),
			StringValue: aws.String(v),
		}
	}
	if len(attrs) == 0 {
		return nil
	}
	return attrs
}

func (s *Sink) buildFIFOParams(msg core.Message) (groupID, dedupID string, err error) {
	if !s.isFIFO {
		return "", "", nil
	}
	groupID = msg.Key
	if groupID == "" {
		groupID = s.messageGroupID
	}
	if groupID == "" {
		return "", "", fmt.Errorf("sqs fifo queue %q requires msg.Key or message_group_id config", s.queueURL)
	}
	return groupID, msg.ID, nil
}

func (s *Sink) Write(ctx context.Context, msg core.Message) error {
	input := &awssqs.SendMessageInput{
		QueueUrl:          aws.String(s.queueURL),
		MessageBody:       aws.String(string(msg.Payload)),
		MessageAttributes: s.buildMessageAttributes(msg.Headers),
	}

	groupID, dedupID, err := s.buildFIFOParams(msg)
	if err != nil {
		return err
	}
	if groupID != "" {
		input.MessageGroupId = aws.String(groupID)
	}
	if dedupID != "" {
		input.MessageDeduplicationId = aws.String(dedupID)
	}

	if _, err := s.client.SendMessage(ctx, input); err != nil {
		return fmt.Errorf("sqs send to %q: %w", s.queueURL, err)
	}
	return nil
}

// WriteBatch sends msgs using SQS SendMessageBatch, chunked by both the
// 10-message count limit and the 256 KiB total payload+attributes byte limit.
// Any entry-level or chunk-level failures are returned in a *core.BatchError keyed
// by the original index in msgs so succeeded messages are not retried.
func (s *Sink) WriteBatch(ctx context.Context, msgs []core.Message) error {
	if len(msgs) == 0 {
		return nil
	}

	batchErrs := make(map[int]error)
	var (
		entries    []types.SendMessageBatchRequestEntry
		origIdxs   []int
		chunkBytes int
	)

	flush := func() {
		if len(entries) == 0 {
			return
		}
		resp, err := s.client.SendMessageBatch(ctx, &awssqs.SendMessageBatchInput{
			QueueUrl: aws.String(s.queueURL),
			Entries:  entries,
		})
		if err != nil {
			wrapped := fmt.Errorf("sqs batch send to %q: %w", s.queueURL, err)
			for _, idx := range origIdxs {
				batchErrs[idx] = wrapped
			}
		} else {
			for _, f := range resp.Failed {
				idx, parseErr := strconv.Atoi(aws.ToString(f.Id))
				if parseErr != nil || idx < 0 || idx >= len(msgs) {
					continue
				}
				batchErrs[idx] = fmt.Errorf("sqs batch send to %q [%s]: %s", s.queueURL, aws.ToString(f.Code), aws.ToString(f.Message))
			}
		}
		entries = entries[:0]
		origIdxs = origIdxs[:0]
		chunkBytes = 0
	}

	for i, msg := range msgs {
		groupID, dedupID, err := s.buildFIFOParams(msg)
		if err != nil {
			batchErrs[i] = err
			continue
		}

		attrs := s.buildMessageAttributes(msg.Headers)
		entry := types.SendMessageBatchRequestEntry{
			Id:                aws.String(strconv.Itoa(i)),
			MessageBody:       aws.String(string(msg.Payload)),
			MessageAttributes: attrs,
		}
		if groupID != "" {
			entry.MessageGroupId = aws.String(groupID)
		}
		if dedupID != "" {
			entry.MessageDeduplicationId = aws.String(dedupID)
		}

		size := estimateEntrySize(msg.Payload, attrs)
		if len(entries) >= maxSQSBatchSize || (len(entries) > 0 && chunkBytes+size > maxSQSBatchBytes) {
			flush()
		}
		entries = append(entries, entry)
		origIdxs = append(origIdxs, i)
		chunkBytes += size
	}
	flush()

	if len(batchErrs) == 0 {
		return nil
	}
	return &core.BatchError{Errors: batchErrs}
}

func estimateEntrySize(body []byte, attrs map[string]types.MessageAttributeValue) int {
	n := len(body)
	for k, v := range attrs {
		n += len(k) + len(aws.ToString(v.DataType)) + len(aws.ToString(v.StringValue))
	}
	return n
}

func (s *Sink) Close() error {
	return nil
}
