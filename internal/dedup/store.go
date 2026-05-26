package dedup

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrInvalidTTL        = errors.New("ttl must be positive")
	ErrInvalidBucketSize = errors.New("bucket size must be positive")
)

type Config struct {
	TTL             time.Duration
	BucketSize      time.Duration
	CleanupInterval time.Duration
}

func DefaultConfig() Config {
	return Config{
		TTL:             6 * time.Minute,
		BucketSize:      time.Second,
		CleanupInterval: time.Second,
	}
}

type Store struct {
	mu           sync.Mutex
	ttl          time.Duration
	bucketSize   time.Duration
	cleanupEvery time.Duration
	buckets      []bucket
	seen         map[string]int64
}

type bucket struct {
	slot        int64
	initialized bool
	ids         map[string]struct{}
}

func New(cfg Config) (*Store, error) {
	if cfg.TTL <= 0 {
		return nil, ErrInvalidTTL
	}
	if cfg.BucketSize <= 0 {
		return nil, ErrInvalidBucketSize
	}
	if cfg.CleanupInterval <= 0 {
		cfg.CleanupInterval = cfg.BucketSize
	}

	bucketCount := int(ceilDuration(cfg.TTL, cfg.BucketSize)) + 1
	if bucketCount <= 0 {
		return nil, fmt.Errorf("invalid bucket count: %d", bucketCount)
	}

	return &Store{
		ttl:          cfg.TTL,
		bucketSize:   cfg.BucketSize,
		cleanupEvery: cfg.CleanupInterval,
		buckets:      make([]bucket, bucketCount),
		seen:         make(map[string]int64),
	}, nil
}

func (s *Store) SeenOrAdd(eventID string, now time.Time) bool {
	if eventID == "" {
		return false
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.expireLocked(now)

	if _, ok := s.seen[eventID]; ok {
		return true
	}

	slot := s.slot(now)
	idx := s.index(slot)
	b := &s.buckets[idx]
	if !b.initialized || b.slot != slot {
		s.clearBucketLocked(b)
		b.slot = slot
		b.initialized = true
		b.ids = make(map[string]struct{})
	}

	b.ids[eventID] = struct{}{}
	s.seen[eventID] = slot

	return false
}

func (s *Store) Forget(eventID string) {
	if eventID == "" {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	slot, ok := s.seen[eventID]
	if !ok {
		return
	}

	idx := s.index(slot)
	b := &s.buckets[idx]
	if b.initialized && b.slot == slot {
		delete(b.ids, eventID)
	}
	delete(s.seen, eventID)
}

func (s *Store) Count(now time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.expireLocked(now)
	return len(s.seen)
}

func (s *Store) Expire(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.expireLocked(now)
}

func (s *Store) RunCleanup(ctx context.Context, now func() time.Time) {
	if now == nil {
		now = time.Now
	}

	ticker := time.NewTicker(s.cleanupEvery)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.Expire(now())
		}
	}
}

func (s *Store) expireLocked(now time.Time) {
	cutoffSlot := s.slot(now.Add(-s.ttl))
	for i := range s.buckets {
		b := &s.buckets[i]
		if b.initialized && b.slot < cutoffSlot {
			s.clearBucketLocked(b)
			b.initialized = false
			b.ids = nil
		}
	}
}

func (s *Store) clearBucketLocked(b *bucket) {
	if !b.initialized || len(b.ids) == 0 {
		return
	}

	for eventID := range b.ids {
		delete(s.seen, eventID)
	}
}

func (s *Store) slot(t time.Time) int64 {
	return t.UnixNano() / int64(s.bucketSize)
}

func (s *Store) index(slot int64) int {
	idx := slot % int64(len(s.buckets))
	if idx < 0 {
		idx += int64(len(s.buckets))
	}
	return int(idx)
}

func ceilDuration(value, unit time.Duration) int64 {
	return (int64(value) + int64(unit) - 1) / int64(unit)
}
