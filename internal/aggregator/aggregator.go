package aggregator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrEmptyQuery    = errors.New("empty query")
	ErrInvalidWeight = errors.New("invalid weight")
	ErrEventTooOld   = errors.New("event is older than window")
	ErrEventInFuture = errors.New("event is too far in the future")
)

type Config struct {
	WindowSize      time.Duration
	BucketSize      time.Duration
	FutureSkew      time.Duration
	CleanupInterval time.Duration
}

func DefaultConfig() Config {
	return Config{
		WindowSize:      5 * time.Minute,
		BucketSize:      time.Second,
		FutureSkew:      5 * time.Second,
		CleanupInterval: time.Second,
	}
}

type CountedQuery struct {
	Query     string
	Timestamp time.Time
	Weight    int64
}

type Aggregator struct {
	mu           sync.Mutex
	windowSize   time.Duration
	bucketSize   time.Duration
	futureSkew   time.Duration
	cleanupEvery time.Duration
	buckets      []bucket
	total        map[string]int64
}

type bucket struct {
	slot        int64
	initialized bool
	counts      map[string]int64
}

func New(cfg Config) (*Aggregator, error) {
	if cfg.WindowSize <= 0 {
		return nil, errors.New("window size must be positive")
	}
	if cfg.BucketSize <= 0 {
		return nil, errors.New("bucket size must be positive")
	}
	if cfg.FutureSkew < 0 {
		return nil, errors.New("future skew must be non-negative")
	}
	if cfg.CleanupInterval <= 0 {
		cfg.CleanupInterval = cfg.BucketSize
	}

	bucketCount := int(ceilDuration(cfg.WindowSize+cfg.FutureSkew, cfg.BucketSize)) + 1
	if bucketCount <= 0 {
		return nil, fmt.Errorf("invalid bucket count: %d", bucketCount)
	}

	return &Aggregator{
		windowSize:   cfg.WindowSize,
		bucketSize:   cfg.BucketSize,
		futureSkew:   cfg.FutureSkew,
		cleanupEvery: cfg.CleanupInterval,
		buckets:      make([]bucket, bucketCount),
		total:        make(map[string]int64),
	}, nil
}

func (a *Aggregator) Add(event CountedQuery, now time.Time) error {
	if event.Query == "" {
		return ErrEmptyQuery
	}
	if event.Weight <= 0 {
		return ErrInvalidWeight
	}
	if event.Timestamp.Before(now.Add(-a.windowSize)) {
		return ErrEventTooOld
	}
	if event.Timestamp.After(now.Add(a.futureSkew)) {
		return ErrEventInFuture
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	a.expireLocked(now)

	slot := a.slot(event.Timestamp)
	idx := a.index(slot)
	b := &a.buckets[idx]
	if !b.initialized || b.slot != slot {
		a.subtractBucketLocked(b)
		b.slot = slot
		b.initialized = true
		b.counts = make(map[string]int64)
	}

	b.counts[event.Query] += event.Weight
	a.total[event.Query] += event.Weight

	return nil
}

func (a *Aggregator) Count(query string, now time.Time) int64 {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.expireLocked(now)
	return a.total[query]
}

func (a *Aggregator) WindowSize() time.Duration {
	return a.windowSize
}

func (a *Aggregator) Totals(now time.Time) map[string]int64 {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.expireLocked(now)

	result := make(map[string]int64, len(a.total))
	for query, count := range a.total {
		result[query] = count
	}

	return result
}

func (a *Aggregator) RunCleanup(ctx context.Context, now func() time.Time) {
	if now == nil {
		now = time.Now
	}

	ticker := time.NewTicker(a.cleanupEvery)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.Expire(now())
		}
	}
}

func (a *Aggregator) Expire(now time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.expireLocked(now)
}

func (a *Aggregator) expireLocked(now time.Time) {
	cutoffSlot := a.slot(now.Add(-a.windowSize))
	for i := range a.buckets {
		b := &a.buckets[i]
		if b.initialized && b.slot < cutoffSlot {
			a.subtractBucketLocked(b)
			b.initialized = false
			b.counts = nil
		}
	}
}

func (a *Aggregator) subtractBucketLocked(b *bucket) {
	if !b.initialized || len(b.counts) == 0 {
		return
	}

	for query, count := range b.counts {
		next := a.total[query] - count
		if next <= 0 {
			delete(a.total, query)
			continue
		}
		a.total[query] = next
	}
}

func (a *Aggregator) slot(t time.Time) int64 {
	return t.UnixNano() / int64(a.bucketSize)
}

func (a *Aggregator) index(slot int64) int {
	idx := slot % int64(len(a.buckets))
	if idx < 0 {
		idx += int64(len(a.buckets))
	}
	return int(idx)
}

func ceilDuration(value, unit time.Duration) int64 {
	return (int64(value) + int64(unit) - 1) / int64(unit)
}
