package redissnapshot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/StepanK17/top-queries-service/internal/aggregator"
	"github.com/redis/go-redis/v9"
)

const defaultKey = "top_queries:latest_snapshot"

var (
	ErrMissingAddr = errors.New("missing redis addr")
	ErrMissingKey  = errors.New("missing redis snapshot key")
	ErrInvalidTTL  = errors.New("redis snapshot ttl must be positive")
	ErrInvalidAge  = errors.New("redis snapshot max age must be positive")
)

type Config struct {
	Addr     string
	Password string
	DB       int
	Key      string
	TTL      time.Duration
	MaxAge   time.Duration
}

type Store struct {
	client redisClient
	key    string
	ttl    time.Duration
	maxAge time.Duration
}

type redisClient interface {
	Set(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd
	Get(ctx context.Context, key string) *redis.StringCmd
	Close() error
}

func New(cfg Config) (*Store, error) {
	if cfg.Addr == "" {
		return nil, ErrMissingAddr
	}
	if cfg.Key == "" {
		cfg.Key = defaultKey
	}
	if cfg.TTL <= 0 {
		return nil, ErrInvalidTTL
	}
	if cfg.MaxAge <= 0 {
		return nil, ErrInvalidAge
	}

	client := redis.NewClient(&redis.Options{
		Addr:     cfg.Addr,
		Password: cfg.Password,
		DB:       cfg.DB,
	})

	return newWithClient(client, cfg.Key, cfg.TTL, cfg.MaxAge)
}

func newWithClient(client redisClient, key string, ttl, maxAge time.Duration) (*Store, error) {
	if client == nil {
		return nil, errors.New("missing redis client")
	}
	if key == "" {
		return nil, ErrMissingKey
	}
	if ttl <= 0 {
		return nil, ErrInvalidTTL
	}
	if maxAge <= 0 {
		return nil, ErrInvalidAge
	}

	return &Store{
		client: client,
		key:    key,
		ttl:    ttl,
		maxAge: maxAge,
	}, nil
}

func (s *Store) Save(ctx context.Context, snapshot aggregator.TopSnapshot) error {
	if snapshot.GeneratedAt.IsZero() {
		return nil
	}
	if snapshot.Recovering {
		return nil
	}
	if snapshot.Items == nil {
		snapshot.Items = []aggregator.TopItem{}
	}

	data, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("marshal redis snapshot: %w", err)
	}
	if err := s.client.Set(ctx, s.key, data, s.ttl).Err(); err != nil {
		return fmt.Errorf("save redis snapshot: %w", err)
	}

	return nil
}

func (s *Store) Load(ctx context.Context, now time.Time) (aggregator.TopSnapshot, bool, error) {
	raw, err := s.client.Get(ctx, s.key).Result()
	if errors.Is(err, redis.Nil) {
		return aggregator.TopSnapshot{}, false, nil
	}
	if err != nil {
		return aggregator.TopSnapshot{}, false, fmt.Errorf("load redis snapshot: %w", err)
	}

	var snapshot aggregator.TopSnapshot
	if err := json.Unmarshal([]byte(raw), &snapshot); err != nil {
		return aggregator.TopSnapshot{}, false, fmt.Errorf("unmarshal redis snapshot: %w", err)
	}
	if snapshot.GeneratedAt.IsZero() {
		return aggregator.TopSnapshot{}, false, nil
	}
	if now.Sub(snapshot.GeneratedAt) > s.maxAge {
		return aggregator.TopSnapshot{}, false, nil
	}
	if snapshot.Items == nil {
		snapshot.Items = []aggregator.TopItem{}
	}
	snapshot.Recovering = true

	return snapshot, true, nil
}

func (s *Store) Close() error {
	return s.client.Close()
}
