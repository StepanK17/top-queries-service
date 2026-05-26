package kafkaconsumer

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/StepanK17/top-queries-service/internal/processor"
	"github.com/segmentio/kafka-go"
)

func TestConsumerCommitsAcceptedMessage(t *testing.T) {
	reader := &fakeReader{
		messages: []kafka.Message{{Value: []byte("event"), Partition: 1, Offset: 42}},
	}
	metrics := &fakeMetrics{}
	consumer := newTestConsumer(reader, fakeProcessor{
		result: processor.Result{Accepted: true, Reason: processor.ReasonProcessed},
	})
	consumer.SetMetrics(metrics)

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(reader.committed) != 1 {
		t.Fatalf("committed messages = %d, want 1", len(reader.committed))
	}
	if reader.committed[0].Offset != 42 {
		t.Fatalf("committed offset = %d, want 42", reader.committed[0].Offset)
	}
	if len(metrics.results) != 1 {
		t.Fatalf("observed results = %d, want 1", len(metrics.results))
	}
	if metrics.commits != 1 {
		t.Fatalf("observed commits = %d, want 1", metrics.commits)
	}
}

func TestConsumerCommitsDroppedMessage(t *testing.T) {
	reader := &fakeReader{
		messages: []kafka.Message{{Value: []byte("{"), Partition: 1, Offset: 43}},
	}
	consumer := newTestConsumer(reader, fakeProcessor{
		result: processor.Result{Dropped: true, Reason: processor.ReasonDecodeError},
	})

	if err := consumer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(reader.committed) != 1 {
		t.Fatalf("committed messages = %d, want 1", len(reader.committed))
	}
}

func TestConsumerDoesNotCommitRetryableMessage(t *testing.T) {
	wantErr := errors.New("temporary failure")
	reader := &fakeReader{
		messages: []kafka.Message{{Value: []byte("event"), Partition: 1, Offset: 44}},
	}
	metrics := &fakeMetrics{}
	consumer := newTestConsumer(reader, fakeProcessor{
		result: processor.Result{
			Retryable: true,
			Reason:    processor.ReasonAggregatorError,
			Err:       wantErr,
		},
	})
	consumer.SetMetrics(metrics)

	err := consumer.Run(context.Background())
	if !errors.Is(err, ErrRetryableResult) {
		t.Fatalf("Run() error = %v, want %v", err, ErrRetryableResult)
	}
	if !errors.Is(err, wantErr) {
		t.Fatalf("Run() error = %v, want wrapped %v", err, wantErr)
	}
	if len(reader.committed) != 0 {
		t.Fatalf("committed messages = %d, want 0", len(reader.committed))
	}
	if len(metrics.results) != 1 {
		t.Fatalf("observed results = %d, want 1", len(metrics.results))
	}
	if metrics.commits != 0 {
		t.Fatalf("observed commits = %d, want 0", metrics.commits)
	}
}

func TestConsumerReturnsFetchError(t *testing.T) {
	wantErr := errors.New("broker unavailable")
	reader := &fakeReader{fetchErr: wantErr}
	metrics := &fakeMetrics{}
	consumer := newTestConsumer(reader, fakeProcessor{})
	consumer.SetMetrics(metrics)

	err := consumer.Run(context.Background())
	if !errors.Is(err, wantErr) {
		t.Fatalf("Run() error = %v, want %v", err, wantErr)
	}
	if metrics.fetchErrors != 1 {
		t.Fatalf("observed fetch errors = %d, want 1", metrics.fetchErrors)
	}
}

func TestConsumerReturnsCommitError(t *testing.T) {
	wantErr := errors.New("commit failed")
	reader := &fakeReader{
		messages:  []kafka.Message{{Value: []byte("event"), Offset: 45}},
		commitErr: wantErr,
	}
	metrics := &fakeMetrics{}
	consumer := newTestConsumer(reader, fakeProcessor{
		result: processor.Result{Accepted: true, Reason: processor.ReasonProcessed},
	})
	consumer.SetMetrics(metrics)

	err := consumer.Run(context.Background())
	if !errors.Is(err, wantErr) {
		t.Fatalf("Run() error = %v, want %v", err, wantErr)
	}
	if metrics.commitErrors != 1 {
		t.Fatalf("observed commit errors = %d, want 1", metrics.commitErrors)
	}
}

func TestNewValidation(t *testing.T) {
	tests := []struct {
		name      string
		cfg       Config
		processor Processor
		want      error
	}{
		{
			name:      "missing brokers",
			cfg:       Config{Topic: "search.events", GroupID: "group"},
			processor: fakeProcessor{},
			want:      ErrMissingBrokers,
		},
		{
			name:      "missing topic",
			cfg:       Config{Brokers: []string{"localhost:9092"}, GroupID: "group"},
			processor: fakeProcessor{},
			want:      ErrMissingTopic,
		},
		{
			name:      "missing group",
			cfg:       Config{Brokers: []string{"localhost:9092"}, Topic: "search.events"},
			processor: fakeProcessor{},
			want:      ErrMissingGroupID,
		},
		{
			name: "missing processor",
			cfg:  Config{Brokers: []string{"localhost:9092"}, Topic: "search.events", GroupID: "group"},
			want: ErrMissingProcessor,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := New(tt.cfg, tt.processor, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if !errors.Is(err, tt.want) {
				t.Fatalf("New() error = %v, want %v", err, tt.want)
			}
		})
	}
}

func newTestConsumer(reader *fakeReader, processor Processor) *Consumer {
	return newWithReader(
		reader,
		processor,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		func() time.Time { return time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC) },
	)
}

type fakeProcessor struct {
	result processor.Result
}

func (p fakeProcessor) Process(context.Context, []byte, time.Time) processor.Result {
	return p.result
}

type fakeReader struct {
	messages  []kafka.Message
	committed []kafka.Message
	fetchErr  error
	commitErr error
	closed    bool
}

func (r *fakeReader) FetchMessage(context.Context) (kafka.Message, error) {
	if r.fetchErr != nil {
		return kafka.Message{}, r.fetchErr
	}
	if len(r.messages) == 0 {
		return kafka.Message{}, context.Canceled
	}

	message := r.messages[0]
	r.messages = r.messages[1:]

	return message, nil
}

func (r *fakeReader) CommitMessages(_ context.Context, messages ...kafka.Message) error {
	if r.commitErr != nil {
		return r.commitErr
	}

	r.committed = append(r.committed, messages...)
	return nil
}

func (r *fakeReader) Close() error {
	r.closed = true
	return nil
}

type fakeMetrics struct {
	results      []processor.Result
	commits      int
	fetchErrors  int
	commitErrors int
}

func (m *fakeMetrics) ObserveKafkaResult(result processor.Result) {
	m.results = append(m.results, result)
}

func (m *fakeMetrics) ObserveKafkaCommit() {
	m.commits++
}

func (m *fakeMetrics) ObserveKafkaFetchError() {
	m.fetchErrors++
}

func (m *fakeMetrics) ObserveKafkaCommitError() {
	m.commitErrors++
}
