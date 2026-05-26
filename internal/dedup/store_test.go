package dedup

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestStoreSeenOrAdd(t *testing.T) {
	now := time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC)
	store := newTestStore(t)

	if store.SeenOrAdd("e1", now) {
		t.Fatal("SeenOrAdd() = true for first event, want false")
	}
	if !store.SeenOrAdd("e1", now.Add(time.Second)) {
		t.Fatal("SeenOrAdd() = false for duplicate event, want true")
	}
	if count := store.Count(now); count != 1 {
		t.Fatalf("Count() = %d, want 1", count)
	}
}

func TestStoreIgnoresEmptyEventID(t *testing.T) {
	store := newTestStore(t)

	if store.SeenOrAdd("", time.Now()) {
		t.Fatal("SeenOrAdd() = true for empty event id, want false")
	}
	if count := store.Count(time.Now()); count != 0 {
		t.Fatalf("Count() = %d, want 0", count)
	}
}

func TestStoreExpiresOldIDs(t *testing.T) {
	now := time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC)
	store := newTestStore(t)

	if store.SeenOrAdd("e1", now) {
		t.Fatal("SeenOrAdd() = true for first event, want false")
	}
	if !store.SeenOrAdd("e1", now.Add(4*time.Second)) {
		t.Fatal("SeenOrAdd() = false before ttl, want true")
	}
	if store.SeenOrAdd("e1", now.Add(7*time.Second)) {
		t.Fatal("SeenOrAdd() = true after ttl, want false")
	}
}

func TestStoreForget(t *testing.T) {
	now := time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC)
	store := newTestStore(t)

	store.SeenOrAdd("e1", now)
	store.Forget("e1")

	if store.SeenOrAdd("e1", now.Add(time.Second)) {
		t.Fatal("SeenOrAdd() = true after Forget(), want false")
	}
}

func TestStoreConcurrentSeenOrAdd(t *testing.T) {
	now := time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC)
	store := newTestStore(t)

	var wg sync.WaitGroup
	duplicates := make(chan bool, 100)
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			duplicates <- store.SeenOrAdd("e1", now)
		}()
	}
	wg.Wait()
	close(duplicates)

	firstSeen := 0
	duplicateSeen := 0
	for duplicate := range duplicates {
		if duplicate {
			duplicateSeen++
			continue
		}
		firstSeen++
	}

	if firstSeen != 1 {
		t.Fatalf("firstSeen = %d, want 1", firstSeen)
	}
	if duplicateSeen != 99 {
		t.Fatalf("duplicateSeen = %d, want 99", duplicateSeen)
	}
}

func TestStoreRunCleanupStopsOnContextCancel(t *testing.T) {
	store := newTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)
		store.RunCleanup(ctx, time.Now)
	}()
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RunCleanup() did not stop after context cancel")
	}
}

func TestNewValidation(t *testing.T) {
	_, err := New(Config{})
	if !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("New() error = %v, want %v", err, ErrInvalidTTL)
	}

	_, err = New(Config{TTL: 5 * time.Second})
	if !errors.Is(err, ErrInvalidBucketSize) {
		t.Fatalf("New() error = %v, want %v", err, ErrInvalidBucketSize)
	}
}

func newTestStore(t *testing.T) *Store {
	t.Helper()

	store, err := New(Config{
		TTL:             5 * time.Second,
		BucketSize:      time.Second,
		CleanupInterval: time.Second,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	return store
}
