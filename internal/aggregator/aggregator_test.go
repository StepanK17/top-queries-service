package aggregator

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestAggregatorAddAndTotals(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)

	mustAdd(t, agg, CountedQuery{Query: "iphone 15", Timestamp: now, Weight: 1}, now)
	mustAdd(t, agg, CountedQuery{Query: "iphone 15", Timestamp: now, Weight: 2}, now)
	mustAdd(t, agg, CountedQuery{Query: "lego", Timestamp: now, Weight: 1}, now)

	totals := agg.Totals(now)
	if totals["iphone 15"] != 3 {
		t.Fatalf("iphone count = %d, want 3", totals["iphone 15"])
	}
	if totals["lego"] != 1 {
		t.Fatalf("lego count = %d, want 1", totals["lego"])
	}
}

func TestAggregatorExpiresOldBuckets(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)

	mustAdd(t, agg, CountedQuery{Query: "old", Timestamp: now.Add(-4 * time.Second), Weight: 1}, now)
	mustAdd(t, agg, CountedQuery{Query: "new", Timestamp: now, Weight: 1}, now)

	totals := agg.Totals(now.Add(2 * time.Second))
	if _, ok := totals["old"]; ok {
		t.Fatalf("old query should be expired, totals=%v", totals)
	}
	if totals["new"] != 1 {
		t.Fatalf("new count = %d, want 1", totals["new"])
	}
}

func TestAggregatorKeepsBoundaryEvent(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)

	mustAdd(t, agg, CountedQuery{Query: "boundary", Timestamp: now.Add(-5 * time.Second), Weight: 1}, now)

	if count := agg.Count("boundary", now); count != 1 {
		t.Fatalf("boundary count = %d, want 1", count)
	}
}

func TestAggregatorRejectsInvalidEvents(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)

	tests := []struct {
		name  string
		event CountedQuery
		want  error
	}{
		{
			name:  "empty query",
			event: CountedQuery{Query: "", Timestamp: now, Weight: 1},
			want:  ErrEmptyQuery,
		},
		{
			name:  "invalid weight",
			event: CountedQuery{Query: "iphone", Timestamp: now, Weight: 0},
			want:  ErrInvalidWeight,
		},
		{
			name:  "too old",
			event: CountedQuery{Query: "iphone", Timestamp: now.Add(-6 * time.Second), Weight: 1},
			want:  ErrEventTooOld,
		},
		{
			name:  "future",
			event: CountedQuery{Query: "iphone", Timestamp: now.Add(3 * time.Second), Weight: 1},
			want:  ErrEventInFuture,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := agg.Add(tt.event, now); !errors.Is(err, tt.want) {
				t.Fatalf("Add() error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestAggregatorAcceptsFutureSkew(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)

	mustAdd(t, agg, CountedQuery{Query: "future", Timestamp: now.Add(time.Second), Weight: 1}, now)

	if count := agg.Count("future", now); count != 1 {
		t.Fatalf("future count = %d, want 1", count)
	}
}

func TestAggregatorRunCleanup(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg, err := New(Config{
		WindowSize:      5 * time.Second,
		BucketSize:      time.Second,
		FutureSkew:      time.Second,
		CleanupInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	mustAdd(t, agg, CountedQuery{Query: "iphone", Timestamp: now, Weight: 1}, now)

	var mu sync.Mutex
	current := now
	nowFunc := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return current
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go agg.RunCleanup(ctx, nowFunc)

	mu.Lock()
	current = now.Add(6 * time.Second)
	mu.Unlock()

	deadline := time.After(200 * time.Millisecond)
	for {
		if count := agg.Count("iphone", now.Add(6*time.Second)); count == 0 {
			return
		}

		select {
		case <-deadline:
			t.Fatal("query was not expired by cleanup")
		default:
			time.Sleep(time.Millisecond)
		}
	}
}

func TestAggregatorConcurrentAddAndTotals(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	agg := newTestAggregator(t)

	const workers = 16
	const perWorker = 100

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for range perWorker {
				if err := agg.Add(CountedQuery{Query: "iphone", Timestamp: now, Weight: 1}, now); err != nil {
					t.Errorf("Add() error = %v", err)
				}
				_ = agg.Totals(now)
			}
		}()
	}
	wg.Wait()

	if count := agg.Count("iphone", now); count != workers*perWorker {
		t.Fatalf("count = %d, want %d", count, workers*perWorker)
	}
}

func newTestAggregator(t *testing.T) *Aggregator {
	t.Helper()

	agg, err := New(Config{
		WindowSize:      5 * time.Second,
		BucketSize:      time.Second,
		FutureSkew:      time.Second,
		CleanupInterval: time.Second,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	return agg
}

func mustAdd(t *testing.T, agg *Aggregator, event CountedQuery, now time.Time) {
	t.Helper()

	if err := agg.Add(event, now); err != nil {
		t.Fatalf("Add() error = %v", err)
	}
}
