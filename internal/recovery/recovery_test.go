package recovery

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/StepanK17/top-queries-service/internal/processor"
)

func TestRunnerReplaysMessagesFromTimestampOffsetToEndOffset(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	log := &fakeLog{
		partitions: []int{0, 1},
		readers: map[int]*fakePartitionReader{
			0: {
				offsetByTimestamp: 1,
				lastOffset:        3,
				messages: []Message{
					{Partition: 0, Offset: 1, Value: []byte("accepted-1")},
					{Partition: 0, Offset: 2, Value: []byte("dropped-1")},
				},
			},
			1: {
				offsetByTimestamp: 5,
				lastOffset:        6,
				messages: []Message{
					{Partition: 1, Offset: 5, Value: []byte("accepted-2")},
				},
			},
		},
	}
	processor := &fakeProcessor{
		results: map[string]processor.Result{
			"accepted-1": {Accepted: true, Reason: processor.ReasonProcessed},
			"dropped-1":  {Dropped: true, Reason: processor.ReasonStopList},
			"accepted-2": {Accepted: true, Reason: processor.ReasonProcessed},
		},
	}
	runner := newTestRunner(t, log, processor)

	result, err := runner.Run(context.Background(), now)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if result.Partitions != 2 {
		t.Fatalf("Partitions = %d, want 2", result.Partitions)
	}
	if result.Messages != 3 {
		t.Fatalf("Messages = %d, want 3", result.Messages)
	}
	if result.Accepted != 2 {
		t.Fatalf("Accepted = %d, want 2", result.Accepted)
	}
	if result.Dropped != 1 {
		t.Fatalf("Dropped = %d, want 1", result.Dropped)
	}
	if len(result.Offsets) != 2 {
		t.Fatalf("len(Offsets) = %d, want 2", len(result.Offsets))
	}
	if result.Offsets[0] != (PartitionOffset{Partition: 0, Offset: 3}) {
		t.Fatalf("Offsets[0] = %+v, want partition 0 offset 3", result.Offsets[0])
	}
	if result.Offsets[1] != (PartitionOffset{Partition: 1, Offset: 6}) {
		t.Fatalf("Offsets[1] = %+v, want partition 1 offset 6", result.Offsets[1])
	}
	if !result.TargetTime.Equal(now.Add(-5 * time.Minute).UTC()) {
		t.Fatalf("TargetTime = %s, want %s", result.TargetTime, now.Add(-5*time.Minute).UTC())
	}
	if log.readers[0].seekOffset != 1 {
		t.Fatalf("partition 0 seek offset = %d, want 1", log.readers[0].seekOffset)
	}
	if log.readers[1].seekOffset != 5 {
		t.Fatalf("partition 1 seek offset = %d, want 5", log.readers[1].seekOffset)
	}
	if !log.readers[0].closed || !log.readers[1].closed {
		t.Fatal("readers should be closed")
	}
}

func TestRunnerSkipsPartitionWhenTimestampOffsetNotFound(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	log := &fakeLog{
		partitions: []int{0},
		readers: map[int]*fakePartitionReader{
			0: {
				offsetByTimestamp: -1,
				lastOffset:        10,
			},
		},
	}
	processor := &fakeProcessor{}
	runner := newTestRunner(t, log, processor)

	result, err := runner.Run(context.Background(), now)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if result.Messages != 0 {
		t.Fatalf("Messages = %d, want 0", result.Messages)
	}
	if len(result.Offsets) != 1 {
		t.Fatalf("len(Offsets) = %d, want 1", len(result.Offsets))
	}
	if result.Offsets[0] != (PartitionOffset{Partition: 0, Offset: 10}) {
		t.Fatalf("Offsets[0] = %+v, want partition 0 offset 10", result.Offsets[0])
	}
	if log.readers[0].seekCalled {
		t.Fatal("Seek() should not be called when no offset was found")
	}
}

func TestRunnerStopsOnRetryableResult(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	wantErr := errors.New("temporary failure")
	log := &fakeLog{
		partitions: []int{0},
		readers: map[int]*fakePartitionReader{
			0: {
				offsetByTimestamp: 0,
				lastOffset:        2,
				messages: []Message{
					{Partition: 0, Offset: 0, Value: []byte("accepted")},
					{Partition: 0, Offset: 1, Value: []byte("retryable")},
				},
			},
		},
	}
	processor := &fakeProcessor{
		results: map[string]processor.Result{
			"accepted":  {Accepted: true, Reason: processor.ReasonProcessed},
			"retryable": {Retryable: true, Reason: processor.ReasonAggregatorError, Err: wantErr},
		},
	}
	runner := newTestRunner(t, log, processor)

	result, err := runner.Run(context.Background(), now)
	if !errors.Is(err, ErrRetryableResult) {
		t.Fatalf("Run() error = %v, want %v", err, ErrRetryableResult)
	}
	if !errors.Is(err, wantErr) {
		t.Fatalf("Run() error = %v, want wrapped %v", err, wantErr)
	}
	if result.Messages != 2 {
		t.Fatalf("Messages = %d, want 2", result.Messages)
	}
	if result.Retryable != 1 {
		t.Fatalf("Retryable = %d, want 1", result.Retryable)
	}
}

func TestRunnerUsesCurrentTimeWhenProcessingMessages(t *testing.T) {
	recoveryStart := time.Now().Add(-time.Hour)
	log := &fakeLog{
		partitions: []int{0},
		readers: map[int]*fakePartitionReader{
			0: {
				offsetByTimestamp: 0,
				lastOffset:        1,
				messages: []Message{
					{Partition: 0, Offset: 0, Value: []byte("accepted")},
				},
			},
		},
	}
	processor := &fakeProcessor{}
	runner := newTestRunner(t, log, processor)

	_, err := runner.Run(context.Background(), recoveryStart)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if len(processor.times) != 1 {
		t.Fatalf("len(processor.times) = %d, want 1", len(processor.times))
	}
	if !processor.times[0].After(recoveryStart.Add(30 * time.Minute)) {
		t.Fatalf("processor time = %s, want current time instead of fixed recovery start %s", processor.times[0], recoveryStart)
	}
}

func TestRunnerReturnsLogErrors(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	wantErr := errors.New("metadata unavailable")
	runner := newTestRunner(t, &fakeLog{partitionsErr: wantErr}, &fakeProcessor{})

	_, err := runner.Run(context.Background(), now)
	if !errors.Is(err, wantErr) {
		t.Fatalf("Run() error = %v, want %v", err, wantErr)
	}
}

func TestNewValidation(t *testing.T) {
	_, err := New(nil, &fakeProcessor{}, Config{})
	if !errors.Is(err, ErrMissingLog) {
		t.Fatalf("New() error = %v, want %v", err, ErrMissingLog)
	}

	_, err = New(&fakeLog{}, nil, Config{})
	if !errors.Is(err, ErrMissingProcessor) {
		t.Fatalf("New() error = %v, want %v", err, ErrMissingProcessor)
	}
}

func newTestRunner(t *testing.T, log Log, processor Processor) *Runner {
	t.Helper()

	runner, err := New(log, processor, Config{WindowSize: 5 * time.Minute})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	return runner
}

type fakeProcessor struct {
	results map[string]processor.Result
	calls   [][]byte
	times   []time.Time
}

func (p *fakeProcessor) Process(_ context.Context, data []byte, now time.Time) processor.Result {
	p.calls = append(p.calls, append([]byte(nil), data...))
	p.times = append(p.times, now)
	if p.results == nil {
		return processor.Result{Accepted: true, Reason: processor.ReasonProcessed}
	}
	if result, ok := p.results[string(data)]; ok {
		return result
	}
	return processor.Result{Accepted: true, Reason: processor.ReasonProcessed}
}

type fakeLog struct {
	partitions    []int
	partitionsErr error
	readers       map[int]*fakePartitionReader
}

func (l *fakeLog) Partitions(context.Context) ([]int, error) {
	if l.partitionsErr != nil {
		return nil, l.partitionsErr
	}
	return append([]int(nil), l.partitions...), nil
}

func (l *fakeLog) OpenPartition(_ context.Context, partition int) (PartitionReader, error) {
	reader := l.readers[partition]
	if reader == nil {
		return nil, errors.New("missing fake partition reader")
	}
	return reader, nil
}

type fakePartitionReader struct {
	offsetByTimestamp int64
	lastOffset        int64
	messages          []Message
	seekOffset        int64
	seekCalled        bool
	closed            bool
}

func (r *fakePartitionReader) OffsetByTimestamp(context.Context, time.Time) (int64, error) {
	return r.offsetByTimestamp, nil
}

func (r *fakePartitionReader) LastOffset(context.Context) (int64, error) {
	return r.lastOffset, nil
}

func (r *fakePartitionReader) Seek(_ context.Context, offset int64) error {
	r.seekCalled = true
	r.seekOffset = offset
	return nil
}

func (r *fakePartitionReader) ReadMessage(context.Context, int) (Message, error) {
	if len(r.messages) == 0 {
		return Message{}, errors.New("unexpected empty fake reader")
	}
	message := r.messages[0]
	r.messages = r.messages[1:]
	return message, nil
}

func (r *fakePartitionReader) Close() error {
	r.closed = true
	return nil
}
