package processor

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/StepanK17/top-queries-service/internal/abuse"
	"github.com/StepanK17/top-queries-service/internal/aggregator"
	"github.com/StepanK17/top-queries-service/internal/dedup"
	"github.com/StepanK17/top-queries-service/internal/policy"
	"github.com/StepanK17/top-queries-service/internal/search"
)

func TestProcessorAcceptsValidEvent(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)
	processor := newTestProcessor(t, agg, nil, newTestAbuseDetector(t, 3))

	result := processor.Process(context.Background(), eventJSON(t, map[string]any{
		"query":      "  IPhone   15  ",
		"session_id": "s1",
		"timestamp":  now,
	}), now)

	if !result.Accepted {
		t.Fatalf("Accepted = false, result=%+v", result)
	}
	if result.Reason != ReasonProcessed {
		t.Fatalf("Reason = %q, want %q", result.Reason, ReasonProcessed)
	}
	if result.Query != "iphone 15" {
		t.Fatalf("Query = %q, want iphone 15", result.Query)
	}
	if count := agg.Count("iphone 15", now); count != 1 {
		t.Fatalf("aggregated count = %d, want 1", count)
	}
}

func TestProcessorDropsDecodeError(t *testing.T) {
	processor := newTestProcessor(t, newTestAggregator(t), nil, newTestAbuseDetector(t, 3))

	result := processor.Process(context.Background(), []byte("{"), time.Now())

	if !result.Dropped {
		t.Fatalf("Dropped = false, result=%+v", result)
	}
	if result.Reason != ReasonDecodeError {
		t.Fatalf("Reason = %q, want %q", result.Reason, ReasonDecodeError)
	}
	if result.Err == nil {
		t.Fatal("Err = nil, want decode error")
	}
}

func TestProcessorDropsValidationError(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	processor := newTestProcessor(t, newTestAggregator(t), nil, newTestAbuseDetector(t, 3))

	result := processor.Process(context.Background(), eventJSON(t, map[string]any{
		"query":      "iphone",
		"session_id": "s1",
	}), now)

	if !result.Dropped {
		t.Fatalf("Dropped = false, result=%+v", result)
	}
	if result.Reason != search.ReasonMissingTimestamp {
		t.Fatalf("Reason = %q, want %q", result.Reason, search.ReasonMissingTimestamp)
	}
	if result.Err == nil {
		t.Fatal("Err = nil, want validation error")
	}
}

func TestProcessorUsesValidationConfig(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)
	detector := newTestAbuseDetector(t, 3)
	processor, err := New(Dependencies{
		Aggregator:    agg,
		AbuseDetector: detector,
	}, Config{
		Validation: search.ValidationConfig{
			WindowSize:    10 * time.Second,
			MaxFutureSkew: time.Second,
		},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	result := processor.Process(context.Background(), eventJSON(t, map[string]any{
		"query":      "iphone",
		"session_id": "s1",
		"timestamp":  now.Add(-30 * time.Second),
	}), now)

	if !result.Dropped {
		t.Fatalf("Dropped = false, result=%+v", result)
	}
	if result.Reason != search.ReasonLateTimestamp {
		t.Fatalf("Reason = %q, want %q", result.Reason, search.ReasonLateTimestamp)
	}
}

func TestProcessorDropsStopListedQuery(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)
	stopList := policy.NewStopList()
	if err := stopList.Add(policy.StopListRule{ID: "r1", Term: "казино", MatchType: policy.MatchToken}); err != nil {
		t.Fatalf("Add() error = %v", err)
	}
	processor := newTestProcessor(t, agg, stopList, newTestAbuseDetector(t, 3))

	result := processor.Process(context.Background(), eventJSON(t, map[string]any{
		"query":      "купить казино",
		"session_id": "s1",
		"timestamp":  now,
	}), now)

	if !result.Dropped {
		t.Fatalf("Dropped = false, result=%+v", result)
	}
	if result.Reason != ReasonStopList {
		t.Fatalf("Reason = %q, want %q", result.Reason, ReasonStopList)
	}
	if count := agg.Count("купить казино", now); count != 0 {
		t.Fatalf("aggregated count = %d, want 0", count)
	}
}

func TestProcessorDropsAbusiveContribution(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)
	processor := newTestProcessor(t, agg, nil, newTestAbuseDetector(t, 3))

	var result Result
	for range 4 {
		result = processor.Process(context.Background(), eventJSON(t, map[string]any{
			"query":      "iphone",
			"session_id": "s1",
			"timestamp":  now,
		}), now)
	}

	if !result.Dropped {
		t.Fatalf("Dropped = false, result=%+v", result)
	}
	if result.Reason != abuse.ReasonSourceQueryLimit {
		t.Fatalf("Reason = %q, want %q", result.Reason, abuse.ReasonSourceQueryLimit)
	}
	if count := agg.Count("iphone", now); count != 3 {
		t.Fatalf("aggregated count = %d, want 3", count)
	}
}

func TestProcessorDropsDuplicateEvent(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)
	processor := newTestProcessorWithDedup(t, agg, nil, newTestAbuseDetector(t, 3), newTestDeduplicator(t))
	event := eventJSON(t, map[string]any{
		"event_id":   "e1",
		"query":      "iphone",
		"session_id": "s1",
		"timestamp":  now,
	})

	first := processor.Process(context.Background(), event, now)
	if !first.Accepted {
		t.Fatalf("first Accepted = false, result=%+v", first)
	}

	duplicate := processor.Process(context.Background(), event, now.Add(time.Second))
	if !duplicate.Dropped {
		t.Fatalf("duplicate Dropped = false, result=%+v", duplicate)
	}
	if duplicate.Reason != ReasonDuplicateEvent {
		t.Fatalf("duplicate Reason = %q, want %q", duplicate.Reason, ReasonDuplicateEvent)
	}
	if count := agg.Count("iphone", now); count != 1 {
		t.Fatalf("aggregated count = %d, want 1", count)
	}
}

func TestProcessorDoesNotDeduplicateEmptyEventID(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)
	processor := newTestProcessorWithDedup(t, agg, nil, newTestAbuseDetector(t, 3), newTestDeduplicator(t))
	event := eventJSON(t, map[string]any{
		"query":      "iphone",
		"session_id": "s1",
		"timestamp":  now,
	})

	first := processor.Process(context.Background(), event, now)
	second := processor.Process(context.Background(), event, now.Add(time.Second))
	if !first.Accepted || !second.Accepted {
		t.Fatalf("events should be accepted without event_id: first=%+v second=%+v", first, second)
	}
	if count := agg.Count("iphone", now.Add(time.Second)); count != 2 {
		t.Fatalf("aggregated count = %d, want 2", count)
	}
}

func TestProcessorReturnsRetryableAggregatorError(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	wantErr := errors.New("write failed")
	processor := newTestProcessor(t, failingAggregator{err: wantErr}, nil, newTestAbuseDetector(t, 3))

	result := processor.Process(context.Background(), eventJSON(t, map[string]any{
		"query":      "iphone",
		"session_id": "s1",
		"timestamp":  now,
	}), now)

	if !result.Retryable {
		t.Fatalf("Retryable = false, result=%+v", result)
	}
	if result.Reason != ReasonAggregatorError {
		t.Fatalf("Reason = %q, want %q", result.Reason, ReasonAggregatorError)
	}
	if !errors.Is(result.Err, wantErr) {
		t.Fatalf("Err = %v, want %v", result.Err, wantErr)
	}
}

func TestProcessorForgetsDedupReservationOnRetryableAggregatorError(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	store := newTestDeduplicator(t)
	detector := newTestAbuseDetector(t, 3)
	wantErr := errors.New("write failed")
	processor := newTestProcessorWithDedup(t, failingAggregator{err: wantErr}, nil, detector, store)
	event := eventJSON(t, map[string]any{
		"event_id":   "e1",
		"query":      "iphone",
		"session_id": "s1",
		"timestamp":  now,
	})

	result := processor.Process(context.Background(), event, now)
	if !result.Retryable {
		t.Fatalf("Retryable = false, result=%+v", result)
	}
	if store.SeenOrAdd("e1", now.Add(time.Second)) {
		t.Fatal("event_id is still reserved after retryable aggregator error")
	}
	if count := detector.Count("iphone", "session:s1", now); count != 0 {
		t.Fatalf("abuse contribution count = %d, want 0 after retryable aggregator error", count)
	}
}

func TestProcessorReturnsRetryableContextError(t *testing.T) {
	processor := newTestProcessor(t, newTestAggregator(t), nil, newTestAbuseDetector(t, 3))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	result := processor.Process(ctx, nil, time.Now())

	if !result.Retryable {
		t.Fatalf("Retryable = false, result=%+v", result)
	}
	if result.Reason != ReasonContextCanceled {
		t.Fatalf("Reason = %q, want %q", result.Reason, ReasonContextCanceled)
	}
	if !errors.Is(result.Err, context.Canceled) {
		t.Fatalf("Err = %v, want context.Canceled", result.Err)
	}
}

func TestProcessorNewValidation(t *testing.T) {
	_, err := New(Dependencies{
		AbuseDetector: newTestAbuseDetector(t, 3),
	}, Config{})
	if !errors.Is(err, ErrMissingAggregator) {
		t.Fatalf("New() error = %v, want %v", err, ErrMissingAggregator)
	}

	_, err = New(Dependencies{
		Aggregator: newTestAggregator(t),
	}, Config{})
	if !errors.Is(err, ErrMissingAbuseDetector) {
		t.Fatalf("New() error = %v, want %v", err, ErrMissingAbuseDetector)
	}
}

type failingAggregator struct {
	err error
}

func (f failingAggregator) Add(aggregator.CountedQuery, time.Time) error {
	return f.err
}

func newTestProcessor(t *testing.T, agg Aggregator, queryPolicy QueryPolicy, detector abuse.AbuseDetector) *Processor {
	t.Helper()

	return newTestProcessorWithDedup(t, agg, queryPolicy, detector, nil)
}

func newTestProcessorWithDedup(t *testing.T, agg Aggregator, queryPolicy QueryPolicy, detector abuse.AbuseDetector, deduplicator Deduplicator) *Processor {
	t.Helper()

	processor, err := New(Dependencies{
		Aggregator:    agg,
		QueryPolicy:   queryPolicy,
		AbuseDetector: detector,
		Deduplicator:  deduplicator,
	}, Config{})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	return processor
}

func newTestAggregator(t *testing.T) *aggregator.Aggregator {
	t.Helper()

	agg, err := aggregator.New(aggregator.Config{
		WindowSize:      5 * time.Second,
		BucketSize:      time.Second,
		FutureSkew:      time.Second,
		CleanupInterval: time.Second,
	})
	if err != nil {
		t.Fatalf("aggregator.New() error = %v", err)
	}

	return agg
}

func newTestAbuseDetector(t *testing.T, maxContributions int64) *abuse.Detector {
	t.Helper()

	detector, err := abuse.New(abuse.Config{
		WindowSize:       5 * time.Second,
		BucketSize:       time.Second,
		FutureSkew:       time.Second,
		CleanupInterval:  time.Second,
		MaxContributions: maxContributions,
	})
	if err != nil {
		t.Fatalf("abuse.New() error = %v", err)
	}

	return detector
}

func newTestDeduplicator(t *testing.T) *dedup.Store {
	t.Helper()

	store, err := dedup.New(dedup.Config{
		TTL:             5 * time.Second,
		BucketSize:      time.Second,
		CleanupInterval: time.Second,
	})
	if err != nil {
		t.Fatalf("dedup.New() error = %v", err)
	}

	return store
}

func eventJSON(t *testing.T, payload map[string]any) []byte {
	t.Helper()

	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	return data
}
