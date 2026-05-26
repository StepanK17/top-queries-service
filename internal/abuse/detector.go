package abuse

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	ReasonAllowed          = "allowed"
	ReasonMissingQuery     = "missing_query"
	ReasonMissingSource    = "missing_source"
	ReasonSourceQueryLimit = "source_query_limit"
	ReasonEventTooOld      = "event_too_old"
	ReasonEventInFuture    = "event_in_future"
)

var (
	ErrInvalidWindowSize      = errors.New("window size must be positive")
	ErrInvalidBucketSize      = errors.New("bucket size must be positive")
	ErrInvalidFutureSkew      = errors.New("future skew must be non-negative")
	ErrInvalidMaxContribution = errors.New("max contribution must be positive")
)

type Config struct {
	WindowSize       time.Duration
	BucketSize       time.Duration
	FutureSkew       time.Duration
	CleanupInterval  time.Duration
	MaxContributions int64
}

func DefaultConfig() Config {
	return Config{
		WindowSize:       5 * time.Minute,
		BucketSize:       time.Second,
		FutureSkew:       5 * time.Second,
		CleanupInterval:  time.Second,
		MaxContributions: 3,
	}
}

type Event struct {
	Query     string
	UserID    string
	SessionID string
	IPHash    string
	Timestamp time.Time
}

type Decision struct {
	Allowed   bool
	Weight    int64
	Reason    string
	SourceKey string
}

type AbuseDetector interface {
	Evaluate(event Event, now time.Time) Decision
}

type Detector struct {
	mu               sync.Mutex
	windowSize       time.Duration
	bucketSize       time.Duration
	futureSkew       time.Duration
	cleanupEvery     time.Duration
	maxContributions int64
	buckets          []bucket
	total            map[contributionKey]int64
}

type bucket struct {
	slot        int64
	initialized bool
	counts      map[contributionKey]int64
}

type contributionKey struct {
	query  string
	source string
}

func New(cfg Config) (*Detector, error) {
	if cfg.WindowSize <= 0 {
		return nil, ErrInvalidWindowSize
	}
	if cfg.BucketSize <= 0 {
		return nil, ErrInvalidBucketSize
	}
	if cfg.FutureSkew < 0 {
		return nil, ErrInvalidFutureSkew
	}
	if cfg.MaxContributions <= 0 {
		return nil, ErrInvalidMaxContribution
	}
	if cfg.CleanupInterval <= 0 {
		cfg.CleanupInterval = cfg.BucketSize
	}

	bucketCount := int(ceilDuration(cfg.WindowSize+cfg.FutureSkew, cfg.BucketSize)) + 1
	if bucketCount <= 0 {
		return nil, fmt.Errorf("invalid bucket count: %d", bucketCount)
	}

	return &Detector{
		windowSize:       cfg.WindowSize,
		bucketSize:       cfg.BucketSize,
		futureSkew:       cfg.FutureSkew,
		cleanupEvery:     cfg.CleanupInterval,
		maxContributions: cfg.MaxContributions,
		buckets:          make([]bucket, bucketCount),
		total:            make(map[contributionKey]int64),
	}, nil
}

func (d *Detector) Evaluate(event Event, now time.Time) Decision {
	if event.Query == "" {
		return Decision{Allowed: false, Reason: ReasonMissingQuery}
	}

	sourceKey := SourceKey(event)
	if sourceKey == "" {
		return Decision{Allowed: false, Reason: ReasonMissingSource}
	}
	if event.Timestamp.Before(now.Add(-d.windowSize)) {
		return Decision{Allowed: false, Reason: ReasonEventTooOld, SourceKey: sourceKey}
	}
	if event.Timestamp.After(now.Add(d.futureSkew)) {
		return Decision{Allowed: false, Reason: ReasonEventInFuture, SourceKey: sourceKey}
	}

	key := contributionKey{query: event.Query, source: sourceKey}

	d.mu.Lock()
	defer d.mu.Unlock()

	d.expireLocked(now)

	if d.total[key] >= d.maxContributions {
		return Decision{
			Allowed:   false,
			Reason:    ReasonSourceQueryLimit,
			SourceKey: sourceKey,
		}
	}

	slot := d.slot(event.Timestamp)
	idx := d.index(slot)
	b := &d.buckets[idx]
	if !b.initialized || b.slot != slot {
		d.subtractBucketLocked(b)
		b.slot = slot
		b.initialized = true
		b.counts = make(map[contributionKey]int64)
	}

	b.counts[key]++
	d.total[key]++

	return Decision{
		Allowed:   true,
		Weight:    1,
		Reason:    ReasonAllowed,
		SourceKey: sourceKey,
	}
}

func (d *Detector) Rollback(event Event, now time.Time) {
	if event.Query == "" {
		return
	}

	sourceKey := SourceKey(event)
	if sourceKey == "" {
		return
	}

	key := contributionKey{query: event.Query, source: sourceKey}
	slot := d.slot(event.Timestamp)
	idx := d.index(slot)

	d.mu.Lock()
	defer d.mu.Unlock()

	d.expireLocked(now)

	b := &d.buckets[idx]
	if !b.initialized || b.slot != slot {
		return
	}

	count := b.counts[key]
	if count <= 0 {
		return
	}
	if count == 1 {
		delete(b.counts, key)
	} else {
		b.counts[key] = count - 1
	}

	next := d.total[key] - 1
	if next <= 0 {
		delete(d.total, key)
		return
	}
	d.total[key] = next
}

func (d *Detector) Count(query, sourceKey string, now time.Time) int64 {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.expireLocked(now)
	return d.total[contributionKey{query: query, source: sourceKey}]
}

func (d *Detector) Expire(now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.expireLocked(now)
}

func (d *Detector) RunCleanup(ctx context.Context, now func() time.Time) {
	if now == nil {
		now = time.Now
	}

	ticker := time.NewTicker(d.cleanupEvery)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.Expire(now())
		}
	}
}

func SourceKey(event Event) string {
	if event.UserID != "" {
		return "user:" + event.UserID
	}
	if event.SessionID != "" {
		return "session:" + event.SessionID
	}
	if event.IPHash != "" {
		return "ip:" + event.IPHash
	}
	return ""
}

func (d *Detector) expireLocked(now time.Time) {
	cutoffSlot := d.slot(now.Add(-d.windowSize))
	for i := range d.buckets {
		b := &d.buckets[i]
		if b.initialized && b.slot < cutoffSlot {
			d.subtractBucketLocked(b)
			b.initialized = false
			b.counts = nil
		}
	}
}

func (d *Detector) subtractBucketLocked(b *bucket) {
	if !b.initialized || len(b.counts) == 0 {
		return
	}

	for key, count := range b.counts {
		next := d.total[key] - count
		if next <= 0 {
			delete(d.total, key)
			continue
		}
		d.total[key] = next
	}
}

func (d *Detector) slot(t time.Time) int64 {
	return t.UnixNano() / int64(d.bucketSize)
}

func (d *Detector) index(slot int64) int {
	idx := slot % int64(len(d.buckets))
	if idx < 0 {
		idx += int64(len(d.buckets))
	}
	return int(idx)
}

func ceilDuration(value, unit time.Duration) int64 {
	return (int64(value) + int64(unit) - 1) / int64(unit)
}
