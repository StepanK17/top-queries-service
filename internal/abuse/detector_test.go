package abuse

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestSourceKeyPriority(t *testing.T) {
	event := Event{
		UserID:    "u1",
		SessionID: "s1",
		IPHash:    "hash",
	}

	if got := SourceKey(event); got != "user:u1" {
		t.Fatalf("SourceKey() = %q, want user:u1", got)
	}

	event.UserID = ""
	if got := SourceKey(event); got != "session:s1" {
		t.Fatalf("SourceKey() = %q, want session:s1", got)
	}

	event.SessionID = ""
	if got := SourceKey(event); got != "ip:hash" {
		t.Fatalf("SourceKey() = %q, want ip:hash", got)
	}
}

func TestDetectorAllowsUpToLimit(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	detector := newTestDetector(t)

	event := Event{Query: "iphone", SessionID: "s1", Timestamp: now}
	for i := 0; i < 3; i++ {
		decision := detector.Evaluate(event, now)
		if !decision.Allowed {
			t.Fatalf("Evaluate #%d allowed = false, reason=%s", i+1, decision.Reason)
		}
		if decision.Weight != 1 {
			t.Fatalf("Weight = %d, want 1", decision.Weight)
		}
	}

	decision := detector.Evaluate(event, now)
	if decision.Allowed {
		t.Fatal("Evaluate #4 allowed = true, want false")
	}
	if decision.Reason != ReasonSourceQueryLimit {
		t.Fatalf("Reason = %q, want %q", decision.Reason, ReasonSourceQueryLimit)
	}
}

func TestDetectorCountsDifferentQueriesAndSourcesSeparately(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	detector := newTestDetector(t)

	for i := 0; i < 3; i++ {
		if !detector.Evaluate(Event{Query: "iphone", SessionID: "s1", Timestamp: now}, now).Allowed {
			t.Fatal("iphone/s1 should be allowed")
		}
	}

	if !detector.Evaluate(Event{Query: "iphone", SessionID: "s2", Timestamp: now}, now).Allowed {
		t.Fatal("same query with different source should be allowed")
	}
	if !detector.Evaluate(Event{Query: "lego", SessionID: "s1", Timestamp: now}, now).Allowed {
		t.Fatal("different query with same source should be allowed")
	}
}

func TestDetectorExpiresOldContributions(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	detector := newTestDetector(t)

	event := Event{Query: "iphone", SessionID: "s1", Timestamp: now}
	for i := 0; i < 3; i++ {
		if !detector.Evaluate(event, now).Allowed {
			t.Fatal("event should be allowed")
		}
	}

	later := now.Add(6 * time.Second)
	if count := detector.Count("iphone", "session:s1", later); count != 0 {
		t.Fatalf("count after expiration = %d, want 0", count)
	}

	if !detector.Evaluate(Event{Query: "iphone", SessionID: "s1", Timestamp: later}, later).Allowed {
		t.Fatal("event should be allowed after old contributions expire")
	}
}

func TestDetectorRollbackRemovesContribution(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	detector := newTestDetector(t)
	event := Event{Query: "iphone", SessionID: "s1", Timestamp: now}

	if !detector.Evaluate(event, now).Allowed {
		t.Fatal("event should be allowed")
	}
	detector.Rollback(event, now)

	if count := detector.Count("iphone", "session:s1", now); count != 0 {
		t.Fatalf("count after rollback = %d, want 0", count)
	}
	if !detector.Evaluate(event, now).Allowed {
		t.Fatal("event should be allowed again after rollback")
	}
}

func TestDetectorRejectsInvalidEvents(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	detector := newTestDetector(t)

	tests := []struct {
		name  string
		event Event
		want  string
	}{
		{
			name:  "missing query",
			event: Event{SessionID: "s1", Timestamp: now},
			want:  ReasonMissingQuery,
		},
		{
			name:  "missing source",
			event: Event{Query: "iphone", Timestamp: now},
			want:  ReasonMissingSource,
		},
		{
			name:  "too old",
			event: Event{Query: "iphone", SessionID: "s1", Timestamp: now.Add(-6 * time.Second)},
			want:  ReasonEventTooOld,
		},
		{
			name:  "future",
			event: Event{Query: "iphone", SessionID: "s1", Timestamp: now.Add(2 * time.Second)},
			want:  ReasonEventInFuture,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			decision := detector.Evaluate(tt.event, now)
			if decision.Allowed {
				t.Fatal("Allowed = true, want false")
			}
			if decision.Reason != tt.want {
				t.Fatalf("Reason = %q, want %q", decision.Reason, tt.want)
			}
		})
	}
}

func TestDetectorNewValidation(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
		want error
	}{
		{
			name: "invalid window",
			cfg: Config{
				WindowSize:       0,
				BucketSize:       time.Second,
				MaxContributions: 3,
			},
			want: ErrInvalidWindowSize,
		},
		{
			name: "invalid bucket",
			cfg: Config{
				WindowSize:       time.Second,
				BucketSize:       0,
				MaxContributions: 3,
			},
			want: ErrInvalidBucketSize,
		},
		{
			name: "invalid future skew",
			cfg: Config{
				WindowSize:       time.Second,
				BucketSize:       time.Second,
				FutureSkew:       -time.Second,
				MaxContributions: 3,
			},
			want: ErrInvalidFutureSkew,
		},
		{
			name: "invalid max contribution",
			cfg: Config{
				WindowSize:       time.Second,
				BucketSize:       time.Second,
				MaxContributions: 0,
			},
			want: ErrInvalidMaxContribution,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := New(tt.cfg); !errors.Is(err, tt.want) {
				t.Fatalf("New() error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestDetectorRunCleanup(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	detector, err := New(Config{
		WindowSize:       5 * time.Second,
		BucketSize:       time.Second,
		FutureSkew:       time.Second,
		CleanupInterval:  time.Millisecond,
		MaxContributions: 3,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	if !detector.Evaluate(Event{Query: "iphone", SessionID: "s1", Timestamp: now}, now).Allowed {
		t.Fatal("event should be allowed")
	}

	var mu sync.Mutex
	current := now
	nowFunc := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return current
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go detector.RunCleanup(ctx, nowFunc)

	mu.Lock()
	current = now.Add(6 * time.Second)
	mu.Unlock()

	deadline := time.After(200 * time.Millisecond)
	for {
		if count := detector.Count("iphone", "session:s1", now.Add(6*time.Second)); count == 0 {
			return
		}

		select {
		case <-deadline:
			t.Fatal("contribution was not expired by cleanup")
		default:
			time.Sleep(time.Millisecond)
		}
	}
}

func TestDetectorConcurrentEvaluate(t *testing.T) {
	now := time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
	detector, err := New(Config{
		WindowSize:       5 * time.Second,
		BucketSize:       time.Second,
		FutureSkew:       time.Second,
		CleanupInterval:  time.Second,
		MaxContributions: 1000,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	const workers = 16
	const perWorker = 20

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for range perWorker {
				decision := detector.Evaluate(Event{Query: "iphone", SessionID: "s1", Timestamp: now}, now)
				if !decision.Allowed {
					t.Errorf("Evaluate() allowed = false, reason=%s", decision.Reason)
				}
			}
		}()
	}
	wg.Wait()

	want := int64(workers * perWorker)
	if got := detector.Count("iphone", "session:s1", now); got != want {
		t.Fatalf("count = %d, want %d", got, want)
	}
}

func newTestDetector(t *testing.T) *Detector {
	t.Helper()

	detector, err := New(Config{
		WindowSize:       5 * time.Second,
		BucketSize:       time.Second,
		FutureSkew:       time.Second,
		CleanupInterval:  time.Second,
		MaxContributions: 3,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	return detector
}
