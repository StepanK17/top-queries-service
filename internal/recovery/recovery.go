package recovery

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/StepanK17/top-queries-service/internal/processor"
)

const defaultMaxBytes = 10e6

var (
	ErrMissingLog       = errors.New("missing recovery log")
	ErrMissingProcessor = errors.New("missing processor")
	ErrRetryableResult  = errors.New("retryable recovery processing result")
)

type Processor interface {
	Process(ctx context.Context, data []byte, now time.Time) processor.Result
}

type Log interface {
	Partitions(ctx context.Context) ([]int, error)
	OpenPartition(ctx context.Context, partition int) (PartitionReader, error)
}

type PartitionReader interface {
	OffsetByTimestamp(ctx context.Context, timestamp time.Time) (int64, error)
	LastOffset(ctx context.Context) (int64, error)
	Seek(ctx context.Context, offset int64) error
	ReadMessage(ctx context.Context, maxBytes int) (Message, error)
	Close() error
}

type Message struct {
	Partition int
	Offset    int64
	Value     []byte
	Time      time.Time
}

type PartitionOffset struct {
	Partition int
	Offset    int64
}

type Config struct {
	WindowSize time.Duration
	MaxBytes   int
}

type Runner struct {
	log       Log
	processor Processor
	window    time.Duration
	maxBytes  int
}

type Result struct {
	StartedAt  time.Time
	TargetTime time.Time
	FinishedAt time.Time
	Partitions int
	Messages   int64
	Accepted   int64
	Dropped    int64
	Retryable  int64
	Offsets    []PartitionOffset
}

func New(log Log, processor Processor, cfg Config) (*Runner, error) {
	if log == nil {
		return nil, ErrMissingLog
	}
	if processor == nil {
		return nil, ErrMissingProcessor
	}
	if cfg.WindowSize <= 0 {
		cfg.WindowSize = 5 * time.Minute
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = defaultMaxBytes
	}

	return &Runner{
		log:       log,
		processor: processor,
		window:    cfg.WindowSize,
		maxBytes:  cfg.MaxBytes,
	}, nil
}

func (r *Runner) Run(ctx context.Context, now time.Time) (Result, error) {
	result := Result{
		StartedAt:  now.UTC(),
		TargetTime: now.Add(-r.window).UTC(),
	}

	partitions, err := r.log.Partitions(ctx)
	if err != nil {
		return result, fmt.Errorf("list recovery partitions: %w", err)
	}
	result.Partitions = len(partitions)

	for _, partition := range partitions {
		if err := r.replayPartition(ctx, partition, now, &result); err != nil {
			return result, err
		}
	}

	result.FinishedAt = time.Now().UTC()
	return result, nil
}

func (r *Runner) replayPartition(ctx context.Context, partition int, now time.Time, result *Result) error {
	reader, err := r.log.OpenPartition(ctx, partition)
	if err != nil {
		return fmt.Errorf("open recovery partition %d: %w", partition, err)
	}
	defer reader.Close()

	startOffset, err := reader.OffsetByTimestamp(ctx, result.TargetTime)
	if err != nil {
		return fmt.Errorf("read recovery offset for partition %d: %w", partition, err)
	}
	endOffset, err := reader.LastOffset(ctx)
	if err != nil {
		return fmt.Errorf("read recovery end offset for partition %d: %w", partition, err)
	}
	result.Offsets = append(result.Offsets, PartitionOffset{
		Partition: partition,
		Offset:    endOffset,
	})
	if startOffset < 0 {
		startOffset = endOffset
	}
	if startOffset >= endOffset {
		return nil
	}
	if err := reader.Seek(ctx, startOffset); err != nil {
		return fmt.Errorf("seek recovery partition %d to offset %d: %w", partition, startOffset, err)
	}

	for nextOffset := startOffset; nextOffset < endOffset; {
		message, err := reader.ReadMessage(ctx, r.maxBytes)
		if err != nil {
			return fmt.Errorf("read recovery message from partition %d offset %d: %w", partition, nextOffset, err)
		}
		if message.Offset >= endOffset {
			return nil
		}

		processResult := r.processor.Process(ctx, message.Value, time.Now())
		result.Messages++
		switch {
		case processResult.Accepted:
			result.Accepted++
		case processResult.Dropped:
			result.Dropped++
		case processResult.Retryable:
			result.Retryable++
			return retryableError(processResult)
		}

		nextOffset = message.Offset + 1
	}

	return nil
}

func retryableError(result processor.Result) error {
	if result.Err != nil {
		return fmt.Errorf("%w: reason=%s: %w", ErrRetryableResult, result.Reason, result.Err)
	}

	return fmt.Errorf("%w: reason=%s", ErrRetryableResult, result.Reason)
}
