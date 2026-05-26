package kafkaproducer

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestProducerSendWritesSearchEvent(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	writer := &fakeWriter{}
	producer := newWithWriter(writer)

	err := producer.Send(context.Background(), SearchEvent{
		EventID:   "event-1",
		Query:     "iphone 15",
		SessionID: "session-1",
		Timestamp: now,
	})
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if len(writer.messages) != 1 {
		t.Fatalf("messages = %d, want 1", len(writer.messages))
	}

	var payload SearchEvent
	if err := json.Unmarshal(writer.messages[0].Value, &payload); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if payload.Query != "iphone 15" {
		t.Fatalf("Query = %q, want iphone 15", payload.Query)
	}
	if payload.SessionID != "session-1" {
		t.Fatalf("SessionID = %q, want session-1", payload.SessionID)
	}
	if !payload.Timestamp.Equal(now) {
		t.Fatalf("Timestamp = %s, want %s", payload.Timestamp, now)
	}
}

func TestProducerSendDefaultsTimestamp(t *testing.T) {
	writer := &fakeWriter{}
	producer := newWithWriter(writer)

	err := producer.Send(context.Background(), SearchEvent{
		EventID:   "event-1",
		Query:     "iphone 15",
		SessionID: "session-1",
	})
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}

	var payload SearchEvent
	if err := json.Unmarshal(writer.messages[0].Value, &payload); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if payload.Timestamp.IsZero() {
		t.Fatal("Timestamp is zero")
	}
}

func TestProducerSendBatchWritesMessages(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	writer := &fakeWriter{}
	producer := newWithWriter(writer)

	err := producer.SendBatch(context.Background(), []SearchEvent{
		{EventID: "event-1", Query: "iphone", SessionID: "session-1", Timestamp: now},
		{EventID: "event-2", Query: "lego", SessionID: "session-2", Timestamp: now},
	})
	if err != nil {
		t.Fatalf("SendBatch() error = %v", err)
	}
	if len(writer.messages) != 2 {
		t.Fatalf("messages = %d, want 2", len(writer.messages))
	}

	var payload SearchEvent
	if err := json.Unmarshal(writer.messages[1].Value, &payload); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if payload.Query != "lego" {
		t.Fatalf("Query = %q, want lego", payload.Query)
	}
}

func TestProducerSendBatchSkipsEmptyBatch(t *testing.T) {
	writer := &fakeWriter{}
	producer := newWithWriter(writer)

	if err := producer.SendBatch(context.Background(), nil); err != nil {
		t.Fatalf("SendBatch() error = %v", err)
	}
	if len(writer.messages) != 0 {
		t.Fatalf("messages = %d, want 0", len(writer.messages))
	}
}

func TestProducerSendValidation(t *testing.T) {
	producer := newWithWriter(&fakeWriter{})

	if err := producer.Send(context.Background(), SearchEvent{}); !errors.Is(err, ErrMissingQuery) {
		t.Fatalf("Send() error = %v, want %v", err, ErrMissingQuery)
	}
	if err := producer.SendBatch(context.Background(), []SearchEvent{{}}); !errors.Is(err, ErrMissingQuery) {
		t.Fatalf("SendBatch() error = %v, want %v", err, ErrMissingQuery)
	}
}

func TestProducerSendWriteError(t *testing.T) {
	wantErr := errors.New("write failed")
	producer := newWithWriter(&fakeWriter{err: wantErr})

	err := producer.Send(context.Background(), SearchEvent{Query: "iphone 15"})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Send() error = %v, want %v", err, wantErr)
	}
}

func TestNewValidation(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
		want error
	}{
		{
			name: "missing brokers",
			cfg:  Config{Topic: "search.events"},
			want: ErrMissingBrokers,
		},
		{
			name: "missing topic",
			cfg:  Config{Brokers: []string{"localhost:9092"}},
			want: ErrMissingTopic,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := New(tt.cfg)
			if !errors.Is(err, tt.want) {
				t.Fatalf("New() error = %v, want %v", err, tt.want)
			}
		})
	}
}

type fakeWriter struct {
	messages []kafka.Message
	err      error
	closed   bool
}

func (w *fakeWriter) WriteMessages(_ context.Context, messages ...kafka.Message) error {
	if w.err != nil {
		return w.err
	}

	w.messages = append(w.messages, messages...)
	return nil
}

func (w *fakeWriter) Close() error {
	w.closed = true
	return nil
}
