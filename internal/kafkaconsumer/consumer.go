package kafkaconsumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/StepanK17/top-queries-service/internal/processor"
	"github.com/segmentio/kafka-go"
)

const (
	defaultMinBytes = 1
	defaultMaxBytes = 10e6
)

var (
	ErrMissingBrokers   = errors.New("missing kafka brokers")
	ErrMissingTopic     = errors.New("missing kafka topic")
	ErrMissingGroupID   = errors.New("missing kafka consumer group")
	ErrMissingProcessor = errors.New("missing processor")
	ErrRetryableResult  = errors.New("retryable processing result")
)

type Processor interface {
	Process(ctx context.Context, data []byte, now time.Time) processor.Result
}

type Config struct {
	Brokers  []string
	Topic    string
	GroupID  string
	MinBytes int
	MaxBytes int
}

type Reader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, messages ...kafka.Message) error
	Close() error
}

type Metrics interface {
	ObserveKafkaResult(result processor.Result)
	ObserveKafkaCommit()
	ObserveKafkaFetchError()
	ObserveKafkaCommitError()
}

type Consumer struct {
	reader    Reader
	processor Processor
	logger    *slog.Logger
	now       func() time.Time
	metrics   Metrics
}

func New(cfg Config, processor Processor, logger *slog.Logger) (*Consumer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, ErrMissingBrokers
	}
	if cfg.Topic == "" {
		return nil, ErrMissingTopic
	}
	if cfg.GroupID == "" {
		return nil, ErrMissingGroupID
	}
	if processor == nil {
		return nil, ErrMissingProcessor
	}
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.MinBytes <= 0 {
		cfg.MinBytes = defaultMinBytes
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = defaultMaxBytes
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  cfg.Brokers,
		Topic:    cfg.Topic,
		GroupID:  cfg.GroupID,
		MinBytes: cfg.MinBytes,
		MaxBytes: cfg.MaxBytes,
	})

	return newWithReader(reader, processor, logger, time.Now), nil
}

func (c *Consumer) Run(ctx context.Context) error {
	for {
		message, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}
			if c.metrics != nil {
				c.metrics.ObserveKafkaFetchError()
			}
			return fmt.Errorf("fetch kafka message: %w", err)
		}

		result := c.processor.Process(ctx, message.Value, c.now())
		if c.metrics != nil {
			c.metrics.ObserveKafkaResult(result)
		}
		if result.Retryable {
			return retryableError(result)
		}

		if result.Dropped {
			c.logger.Debug("drop kafka message",
				slog.String("reason", result.Reason),
				slog.String("query", result.Query),
				slog.Int("partition", message.Partition),
				slog.Int64("offset", message.Offset),
			)
		}

		if err := c.reader.CommitMessages(ctx, message); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}
			if c.metrics != nil {
				c.metrics.ObserveKafkaCommitError()
			}
			return fmt.Errorf("commit kafka message: %w", err)
		}
		if c.metrics != nil {
			c.metrics.ObserveKafkaCommit()
		}
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

func (c *Consumer) SetMetrics(metrics Metrics) {
	c.metrics = metrics
}

func newWithReader(reader Reader, processor Processor, logger *slog.Logger, now func() time.Time) *Consumer {
	if logger == nil {
		logger = slog.Default()
	}
	if now == nil {
		now = time.Now
	}

	return &Consumer{
		reader:    reader,
		processor: processor,
		logger:    logger,
		now:       now,
	}
}

func retryableError(result processor.Result) error {
	if result.Err != nil {
		return fmt.Errorf("%w: reason=%s: %w", ErrRetryableResult, result.Reason, result.Err)
	}

	return fmt.Errorf("%w: reason=%s", ErrRetryableResult, result.Reason)
}
