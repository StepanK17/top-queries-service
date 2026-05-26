package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultHTTPAddr           = ":8080"
	defaultShutdownTimeout    = 10 * time.Second
	defaultHTTPReadTimeout    = 10 * time.Second
	defaultHTTPWriteTimeout   = 10 * time.Second
	defaultHTTPIdleTimeout    = 60 * time.Second
	defaultStopListMaxBody    = int64(1 << 20)
	defaultTopDefaultLimit    = 10
	defaultTopMaxLimit        = 100
	defaultKafkaBrokers       = "localhost:9092"
	defaultKafkaTopic         = "search.events"
	defaultKafkaConsumerGroup = "top-queries-service"
	defaultRedisAddr          = "localhost:6379"
	defaultRedisSnapshotKey   = "top_queries:latest_snapshot"
	defaultRedisSnapshotTTL   = 60 * time.Second
	defaultRedisSnapshotAge   = 10 * time.Second
	defaultWindowSize         = 5 * time.Minute
	defaultBucketSize         = time.Second
	defaultFutureSkew         = 5 * time.Second
	defaultCleanupInterval    = time.Second
	defaultSnapshotMaxItems   = 1000
	defaultSnapshotRebuild    = time.Second
	defaultAbuseMaxContribs   = 3
)

type Config struct {
	HTTPAddr           string
	ShutdownTimeout    time.Duration
	HTTPReadTimeout    time.Duration
	HTTPWriteTimeout   time.Duration
	HTTPIdleTimeout    time.Duration
	StopListMaxBody    int64
	TopDefaultLimit    int
	TopMaxLimit        int
	KafkaBrokers       []string
	KafkaTopic         string
	KafkaConsumerGroup string
	RedisAddr          string
	RedisPassword      string
	RedisDB            int
	RedisSnapshotKey   string
	RedisSnapshotTTL   time.Duration
	RedisSnapshotAge   time.Duration
	WindowSize         time.Duration
	BucketSize         time.Duration
	FutureSkew         time.Duration
	CleanupInterval    time.Duration
	SnapshotMaxItems   int
	SnapshotRebuild    time.Duration
	AbuseMaxContribs   int64
}

func Load() (Config, error) {
	cfg := Config{
		HTTPAddr:           getEnv("HTTP_ADDR", defaultHTTPAddr),
		ShutdownTimeout:    defaultShutdownTimeout,
		HTTPReadTimeout:    defaultHTTPReadTimeout,
		HTTPWriteTimeout:   defaultHTTPWriteTimeout,
		HTTPIdleTimeout:    defaultHTTPIdleTimeout,
		StopListMaxBody:    defaultStopListMaxBody,
		TopDefaultLimit:    defaultTopDefaultLimit,
		TopMaxLimit:        defaultTopMaxLimit,
		KafkaBrokers:       splitCSV(getEnv("KAFKA_BROKERS", defaultKafkaBrokers)),
		KafkaTopic:         getEnv("KAFKA_TOPIC", defaultKafkaTopic),
		KafkaConsumerGroup: getEnv("KAFKA_CONSUMER_GROUP", defaultKafkaConsumerGroup),
		RedisAddr:          getEnv("REDIS_ADDR", defaultRedisAddr),
		RedisPassword:      os.Getenv("REDIS_PASSWORD"),
		RedisSnapshotKey:   getEnv("REDIS_SNAPSHOT_KEY", defaultRedisSnapshotKey),
		RedisSnapshotTTL:   defaultRedisSnapshotTTL,
		RedisSnapshotAge:   defaultRedisSnapshotAge,
		WindowSize:         defaultWindowSize,
		BucketSize:         defaultBucketSize,
		FutureSkew:         defaultFutureSkew,
		CleanupInterval:    defaultCleanupInterval,
		SnapshotMaxItems:   defaultSnapshotMaxItems,
		SnapshotRebuild:    defaultSnapshotRebuild,
		AbuseMaxContribs:   defaultAbuseMaxContribs,
	}

	var err error
	if cfg.ShutdownTimeout, err = getPositiveDurationEnv("SHUTDOWN_TIMEOUT_SECONDS", cfg.ShutdownTimeout); err != nil {
		return Config{}, err
	}
	if cfg.HTTPReadTimeout, err = getPositiveDurationEnv("HTTP_READ_TIMEOUT_SECONDS", cfg.HTTPReadTimeout); err != nil {
		return Config{}, err
	}
	if cfg.HTTPWriteTimeout, err = getPositiveDurationEnv("HTTP_WRITE_TIMEOUT_SECONDS", cfg.HTTPWriteTimeout); err != nil {
		return Config{}, err
	}
	if cfg.HTTPIdleTimeout, err = getPositiveDurationEnv("HTTP_IDLE_TIMEOUT_SECONDS", cfg.HTTPIdleTimeout); err != nil {
		return Config{}, err
	}

	if raw := os.Getenv("TOP_DEFAULT_LIMIT"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil {
			return Config{}, fmt.Errorf("parse TOP_DEFAULT_LIMIT: %w", err)
		}
		cfg.TopDefaultLimit = value
	}

	if raw := os.Getenv("TOP_MAX_LIMIT"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil {
			return Config{}, fmt.Errorf("parse TOP_MAX_LIMIT: %w", err)
		}
		cfg.TopMaxLimit = value
	}
	if raw := os.Getenv("STOP_LIST_MAX_BODY_BYTES"); raw != "" {
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return Config{}, fmt.Errorf("parse STOP_LIST_MAX_BODY_BYTES: %w", err)
		}
		cfg.StopListMaxBody = value
	}
	if raw := os.Getenv("REDIS_DB"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil {
			return Config{}, fmt.Errorf("parse REDIS_DB: %w", err)
		}
		cfg.RedisDB = value
	}
	if cfg.RedisSnapshotTTL, err = getPositiveDurationEnv("REDIS_SNAPSHOT_TTL_SECONDS", cfg.RedisSnapshotTTL); err != nil {
		return Config{}, err
	}
	if cfg.RedisSnapshotAge, err = getPositiveDurationEnv("REDIS_SNAPSHOT_MAX_AGE_SECONDS", cfg.RedisSnapshotAge); err != nil {
		return Config{}, err
	}
	if cfg.WindowSize, err = getPositiveDurationEnv("WINDOW_SIZE_SECONDS", cfg.WindowSize); err != nil {
		return Config{}, err
	}
	if cfg.BucketSize, err = getPositiveDurationEnv("BUCKET_SIZE_SECONDS", cfg.BucketSize); err != nil {
		return Config{}, err
	}
	if cfg.FutureSkew, err = getNonNegativeDurationEnv("FUTURE_SKEW_SECONDS", cfg.FutureSkew); err != nil {
		return Config{}, err
	}
	if cfg.CleanupInterval, err = getPositiveDurationEnv("CLEANUP_INTERVAL_SECONDS", cfg.CleanupInterval); err != nil {
		return Config{}, err
	}
	if cfg.SnapshotRebuild, err = getPositiveDurationEnv("SNAPSHOT_REBUILD_INTERVAL_SECONDS", cfg.SnapshotRebuild); err != nil {
		return Config{}, err
	}
	if raw := os.Getenv("SNAPSHOT_MAX_ITEMS"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil {
			return Config{}, fmt.Errorf("parse SNAPSHOT_MAX_ITEMS: %w", err)
		}
		cfg.SnapshotMaxItems = value
	}
	if raw := os.Getenv("ABUSE_MAX_CONTRIBUTIONS"); raw != "" {
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return Config{}, fmt.Errorf("parse ABUSE_MAX_CONTRIBUTIONS: %w", err)
		}
		cfg.AbuseMaxContribs = value
	}

	if cfg.TopDefaultLimit <= 0 {
		return Config{}, errors.New("TOP_DEFAULT_LIMIT must be positive")
	}
	if cfg.TopMaxLimit <= 0 {
		return Config{}, errors.New("TOP_MAX_LIMIT must be positive")
	}
	if cfg.TopDefaultLimit > cfg.TopMaxLimit {
		return Config{}, errors.New("TOP_DEFAULT_LIMIT must be less than or equal to TOP_MAX_LIMIT")
	}
	if cfg.StopListMaxBody <= 0 {
		return Config{}, errors.New("STOP_LIST_MAX_BODY_BYTES must be positive")
	}
	if len(cfg.KafkaBrokers) == 0 {
		return Config{}, errors.New("KAFKA_BROKERS must not be empty")
	}
	if strings.TrimSpace(cfg.KafkaTopic) == "" {
		return Config{}, errors.New("KAFKA_TOPIC must not be empty")
	}
	if strings.TrimSpace(cfg.KafkaConsumerGroup) == "" {
		return Config{}, errors.New("KAFKA_CONSUMER_GROUP must not be empty")
	}
	if cfg.RedisDB < 0 {
		return Config{}, errors.New("REDIS_DB must be non-negative")
	}
	if strings.TrimSpace(cfg.RedisSnapshotKey) == "" {
		return Config{}, errors.New("REDIS_SNAPSHOT_KEY must not be empty")
	}
	if cfg.SnapshotMaxItems <= 0 {
		return Config{}, errors.New("SNAPSHOT_MAX_ITEMS must be positive")
	}
	if cfg.AbuseMaxContribs <= 0 {
		return Config{}, errors.New("ABUSE_MAX_CONTRIBUTIONS must be positive")
	}
	if cfg.BucketSize > cfg.WindowSize {
		return Config{}, errors.New("BUCKET_SIZE_SECONDS must be less than or equal to WINDOW_SIZE_SECONDS")
	}

	return cfg, nil
}

func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	values := make([]string, 0, len(parts))
	for _, part := range parts {
		value := strings.TrimSpace(part)
		if value == "" {
			continue
		}
		values = append(values, value)
	}

	return values
}

func getPositiveDurationEnv(key string, fallback time.Duration) (time.Duration, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback, nil
	}

	seconds, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}
	if seconds <= 0 {
		return 0, fmt.Errorf("%s must be positive", key)
	}

	return time.Duration(seconds) * time.Second, nil
}

func getNonNegativeDurationEnv(key string, fallback time.Duration) (time.Duration, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback, nil
	}

	seconds, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}
	if seconds < 0 {
		return 0, fmt.Errorf("%s must be non-negative", key)
	}

	return time.Duration(seconds) * time.Second, nil
}
