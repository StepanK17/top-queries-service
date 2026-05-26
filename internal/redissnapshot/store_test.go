package redissnapshot

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/StepanK17/top-queries-service/internal/aggregator"
	"github.com/redis/go-redis/v9"
)

func TestStoreSaveAndLoadFreshSnapshot(t *testing.T) {
	now := time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC)
	client := newFakeRedisClient()
	store := newTestStore(t, client)

	err := store.Save(context.Background(), aggregator.TopSnapshot{
		WindowSeconds:       300,
		ActualWindowSeconds: 300,
		GeneratedAt:         now,
		Items: []aggregator.TopItem{
			{Query: "iphone", Count: 10},
		},
	})
	if err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	snapshot, ok, err := store.Load(context.Background(), now.Add(3*time.Second))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if !ok {
		t.Fatal("Load() ok = false, want true")
	}
	if !snapshot.Recovering {
		t.Fatal("snapshot.Recovering = false, want true for fallback")
	}
	if snapshot.Items[0].Query != "iphone" || snapshot.Items[0].Count != 10 {
		t.Fatalf("snapshot.Items[0] = %+v, want iphone count 10", snapshot.Items[0])
	}
	if client.ttl != time.Minute {
		t.Fatalf("ttl = %s, want 1m", client.ttl)
	}
}

func TestStoreSaveSkipsRecoveringSnapshot(t *testing.T) {
	client := newFakeRedisClient()
	store := newTestStore(t, client)

	err := store.Save(context.Background(), aggregator.TopSnapshot{
		GeneratedAt: time.Now(),
		Recovering:  true,
	})
	if err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	if client.value != "" {
		t.Fatal("recovering snapshot should not be saved")
	}
}

func TestStoreLoadSkipsMissingAndStaleSnapshot(t *testing.T) {
	now := time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC)
	client := newFakeRedisClient()
	store := newTestStore(t, client)

	_, ok, err := store.Load(context.Background(), now)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if ok {
		t.Fatal("Load() ok = true for missing key, want false")
	}

	err = store.Save(context.Background(), aggregator.TopSnapshot{
		GeneratedAt: now.Add(-20 * time.Second),
		Items:       []aggregator.TopItem{{Query: "iphone", Count: 10}},
	})
	if err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	_, ok, err = store.Load(context.Background(), now)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if ok {
		t.Fatal("Load() ok = true for stale snapshot, want false")
	}
}

func TestStoreLoadReturnsCorruptedJSONError(t *testing.T) {
	client := newFakeRedisClient()
	client.value = "{"
	store := newTestStore(t, client)

	_, _, err := store.Load(context.Background(), time.Now())
	if err == nil {
		t.Fatal("Load() error = nil, want corrupted json error")
	}
}

func TestStoreReturnsRedisErrors(t *testing.T) {
	wantErr := errors.New("redis unavailable")
	client := newFakeRedisClient()
	client.setErr = wantErr
	store := newTestStore(t, client)

	err := store.Save(context.Background(), aggregator.TopSnapshot{GeneratedAt: time.Now()})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Save() error = %v, want wrapped %v", err, wantErr)
	}

	client.setErr = nil
	client.getErr = wantErr
	_, _, err = store.Load(context.Background(), time.Now())
	if !errors.Is(err, wantErr) {
		t.Fatalf("Load() error = %v, want wrapped %v", err, wantErr)
	}
}

func TestNewValidation(t *testing.T) {
	_, err := New(Config{})
	if !errors.Is(err, ErrMissingAddr) {
		t.Fatalf("New() error = %v, want %v", err, ErrMissingAddr)
	}

	_, err = newWithClient(newFakeRedisClient(), "", time.Minute, 10*time.Second)
	if !errors.Is(err, ErrMissingKey) {
		t.Fatalf("newWithClient() error = %v, want %v", err, ErrMissingKey)
	}

	_, err = newWithClient(newFakeRedisClient(), "key", 0, 10*time.Second)
	if !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("newWithClient() error = %v, want %v", err, ErrInvalidTTL)
	}

	_, err = newWithClient(newFakeRedisClient(), "key", time.Minute, 0)
	if !errors.Is(err, ErrInvalidAge) {
		t.Fatalf("newWithClient() error = %v, want %v", err, ErrInvalidAge)
	}
}

func newTestStore(t *testing.T, client *fakeRedisClient) *Store {
	t.Helper()

	store, err := newWithClient(client, "top_queries:latest_snapshot", time.Minute, 10*time.Second)
	if err != nil {
		t.Fatalf("newWithClient() error = %v", err)
	}

	return store
}

type fakeRedisClient struct {
	value  string
	ttl    time.Duration
	setErr error
	getErr error
}

func newFakeRedisClient() *fakeRedisClient {
	return &fakeRedisClient{}
}

func (c *fakeRedisClient) Set(_ context.Context, _ string, value any, expiration time.Duration) *redis.StatusCmd {
	cmd := redis.NewStatusCmd(context.Background())
	if c.setErr != nil {
		cmd.SetErr(c.setErr)
		return cmd
	}
	switch typed := value.(type) {
	case []byte:
		c.value = string(typed)
	case string:
		c.value = typed
	default:
		c.value = ""
	}
	c.ttl = expiration
	return cmd
}

func (c *fakeRedisClient) Get(context.Context, string) *redis.StringCmd {
	cmd := redis.NewStringCmd(context.Background())
	if c.getErr != nil {
		cmd.SetErr(c.getErr)
		return cmd
	}
	if c.value == "" {
		cmd.SetErr(redis.Nil)
		return cmd
	}
	cmd.SetVal(c.value)
	return cmd
}

func (c *fakeRedisClient) Close() error {
	return nil
}
