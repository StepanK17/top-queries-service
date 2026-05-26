package config

import (
	"reflect"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.HTTPAddr != defaultHTTPAddr {
		t.Fatalf("HTTPAddr = %q, want %q", cfg.HTTPAddr, defaultHTTPAddr)
	}
	if cfg.ShutdownTimeout != defaultShutdownTimeout {
		t.Fatalf("ShutdownTimeout = %s, want %s", cfg.ShutdownTimeout, defaultShutdownTimeout)
	}
	if cfg.HTTPReadTimeout != defaultHTTPReadTimeout {
		t.Fatalf("HTTPReadTimeout = %s, want %s", cfg.HTTPReadTimeout, defaultHTTPReadTimeout)
	}
	if cfg.HTTPWriteTimeout != defaultHTTPWriteTimeout {
		t.Fatalf("HTTPWriteTimeout = %s, want %s", cfg.HTTPWriteTimeout, defaultHTTPWriteTimeout)
	}
	if cfg.HTTPIdleTimeout != defaultHTTPIdleTimeout {
		t.Fatalf("HTTPIdleTimeout = %s, want %s", cfg.HTTPIdleTimeout, defaultHTTPIdleTimeout)
	}
	if cfg.StopListMaxBody != defaultStopListMaxBody {
		t.Fatalf("StopListMaxBody = %d, want %d", cfg.StopListMaxBody, defaultStopListMaxBody)
	}
	if cfg.TopDefaultLimit != defaultTopDefaultLimit {
		t.Fatalf("TopDefaultLimit = %d, want %d", cfg.TopDefaultLimit, defaultTopDefaultLimit)
	}
	if cfg.TopMaxLimit != defaultTopMaxLimit {
		t.Fatalf("TopMaxLimit = %d, want %d", cfg.TopMaxLimit, defaultTopMaxLimit)
	}
	if !reflect.DeepEqual(cfg.KafkaBrokers, []string{defaultKafkaBrokers}) {
		t.Fatalf("KafkaBrokers = %v, want [%s]", cfg.KafkaBrokers, defaultKafkaBrokers)
	}
	if cfg.KafkaTopic != defaultKafkaTopic {
		t.Fatalf("KafkaTopic = %q, want %q", cfg.KafkaTopic, defaultKafkaTopic)
	}
	if cfg.KafkaConsumerGroup != defaultKafkaConsumerGroup {
		t.Fatalf("KafkaConsumerGroup = %q, want %q", cfg.KafkaConsumerGroup, defaultKafkaConsumerGroup)
	}
	if cfg.RedisAddr != defaultRedisAddr {
		t.Fatalf("RedisAddr = %q, want %q", cfg.RedisAddr, defaultRedisAddr)
	}
	if cfg.RedisSnapshotKey != defaultRedisSnapshotKey {
		t.Fatalf("RedisSnapshotKey = %q, want %q", cfg.RedisSnapshotKey, defaultRedisSnapshotKey)
	}
	if cfg.RedisSnapshotTTL != defaultRedisSnapshotTTL {
		t.Fatalf("RedisSnapshotTTL = %s, want %s", cfg.RedisSnapshotTTL, defaultRedisSnapshotTTL)
	}
	if cfg.RedisSnapshotAge != defaultRedisSnapshotAge {
		t.Fatalf("RedisSnapshotAge = %s, want %s", cfg.RedisSnapshotAge, defaultRedisSnapshotAge)
	}
	if cfg.WindowSize != defaultWindowSize {
		t.Fatalf("WindowSize = %s, want %s", cfg.WindowSize, defaultWindowSize)
	}
	if cfg.BucketSize != defaultBucketSize {
		t.Fatalf("BucketSize = %s, want %s", cfg.BucketSize, defaultBucketSize)
	}
	if cfg.FutureSkew != defaultFutureSkew {
		t.Fatalf("FutureSkew = %s, want %s", cfg.FutureSkew, defaultFutureSkew)
	}
	if cfg.CleanupInterval != defaultCleanupInterval {
		t.Fatalf("CleanupInterval = %s, want %s", cfg.CleanupInterval, defaultCleanupInterval)
	}
	if cfg.SnapshotMaxItems != defaultSnapshotMaxItems {
		t.Fatalf("SnapshotMaxItems = %d, want %d", cfg.SnapshotMaxItems, defaultSnapshotMaxItems)
	}
	if cfg.SnapshotRebuild != defaultSnapshotRebuild {
		t.Fatalf("SnapshotRebuild = %s, want %s", cfg.SnapshotRebuild, defaultSnapshotRebuild)
	}
	if cfg.AbuseMaxContribs != defaultAbuseMaxContribs {
		t.Fatalf("AbuseMaxContribs = %d, want %d", cfg.AbuseMaxContribs, defaultAbuseMaxContribs)
	}
}

func TestLoadEnvOverrides(t *testing.T) {
	t.Setenv("HTTP_ADDR", ":9090")
	t.Setenv("SHUTDOWN_TIMEOUT_SECONDS", "15")
	t.Setenv("HTTP_READ_TIMEOUT_SECONDS", "11")
	t.Setenv("HTTP_WRITE_TIMEOUT_SECONDS", "12")
	t.Setenv("HTTP_IDLE_TIMEOUT_SECONDS", "61")
	t.Setenv("STOP_LIST_MAX_BODY_BYTES", "2048")
	t.Setenv("TOP_DEFAULT_LIMIT", "20")
	t.Setenv("TOP_MAX_LIMIT", "200")
	t.Setenv("KAFKA_BROKERS", "kafka-1:9092, kafka-2:9092")
	t.Setenv("KAFKA_TOPIC", "custom.search.events")
	t.Setenv("KAFKA_CONSUMER_GROUP", "custom-group")
	t.Setenv("REDIS_ADDR", "redis:6379")
	t.Setenv("REDIS_PASSWORD", "secret")
	t.Setenv("REDIS_DB", "2")
	t.Setenv("REDIS_SNAPSHOT_KEY", "custom:key")
	t.Setenv("REDIS_SNAPSHOT_TTL_SECONDS", "120")
	t.Setenv("REDIS_SNAPSHOT_MAX_AGE_SECONDS", "15")
	t.Setenv("WINDOW_SIZE_SECONDS", "600")
	t.Setenv("BUCKET_SIZE_SECONDS", "2")
	t.Setenv("FUTURE_SKEW_SECONDS", "7")
	t.Setenv("CLEANUP_INTERVAL_SECONDS", "3")
	t.Setenv("SNAPSHOT_MAX_ITEMS", "500")
	t.Setenv("SNAPSHOT_REBUILD_INTERVAL_SECONDS", "4")
	t.Setenv("ABUSE_MAX_CONTRIBUTIONS", "5")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.HTTPAddr != ":9090" {
		t.Fatalf("HTTPAddr = %q, want :9090", cfg.HTTPAddr)
	}
	if cfg.ShutdownTimeout != 15*time.Second {
		t.Fatalf("ShutdownTimeout = %s, want 15s", cfg.ShutdownTimeout)
	}
	if cfg.HTTPReadTimeout != 11*time.Second {
		t.Fatalf("HTTPReadTimeout = %s, want 11s", cfg.HTTPReadTimeout)
	}
	if cfg.HTTPWriteTimeout != 12*time.Second {
		t.Fatalf("HTTPWriteTimeout = %s, want 12s", cfg.HTTPWriteTimeout)
	}
	if cfg.HTTPIdleTimeout != 61*time.Second {
		t.Fatalf("HTTPIdleTimeout = %s, want 61s", cfg.HTTPIdleTimeout)
	}
	if cfg.StopListMaxBody != 2048 {
		t.Fatalf("StopListMaxBody = %d, want 2048", cfg.StopListMaxBody)
	}
	if cfg.TopDefaultLimit != 20 {
		t.Fatalf("TopDefaultLimit = %d, want 20", cfg.TopDefaultLimit)
	}
	if cfg.TopMaxLimit != 200 {
		t.Fatalf("TopMaxLimit = %d, want 200", cfg.TopMaxLimit)
	}
	if !reflect.DeepEqual(cfg.KafkaBrokers, []string{"kafka-1:9092", "kafka-2:9092"}) {
		t.Fatalf("KafkaBrokers = %v, want [kafka-1:9092 kafka-2:9092]", cfg.KafkaBrokers)
	}
	if cfg.KafkaTopic != "custom.search.events" {
		t.Fatalf("KafkaTopic = %q, want custom.search.events", cfg.KafkaTopic)
	}
	if cfg.KafkaConsumerGroup != "custom-group" {
		t.Fatalf("KafkaConsumerGroup = %q, want custom-group", cfg.KafkaConsumerGroup)
	}
	if cfg.RedisAddr != "redis:6379" {
		t.Fatalf("RedisAddr = %q, want redis:6379", cfg.RedisAddr)
	}
	if cfg.RedisPassword != "secret" {
		t.Fatalf("RedisPassword = %q, want secret", cfg.RedisPassword)
	}
	if cfg.RedisDB != 2 {
		t.Fatalf("RedisDB = %d, want 2", cfg.RedisDB)
	}
	if cfg.RedisSnapshotKey != "custom:key" {
		t.Fatalf("RedisSnapshotKey = %q, want custom:key", cfg.RedisSnapshotKey)
	}
	if cfg.RedisSnapshotTTL != 120*time.Second {
		t.Fatalf("RedisSnapshotTTL = %s, want 120s", cfg.RedisSnapshotTTL)
	}
	if cfg.RedisSnapshotAge != 15*time.Second {
		t.Fatalf("RedisSnapshotAge = %s, want 15s", cfg.RedisSnapshotAge)
	}
	if cfg.WindowSize != 600*time.Second {
		t.Fatalf("WindowSize = %s, want 600s", cfg.WindowSize)
	}
	if cfg.BucketSize != 2*time.Second {
		t.Fatalf("BucketSize = %s, want 2s", cfg.BucketSize)
	}
	if cfg.FutureSkew != 7*time.Second {
		t.Fatalf("FutureSkew = %s, want 7s", cfg.FutureSkew)
	}
	if cfg.CleanupInterval != 3*time.Second {
		t.Fatalf("CleanupInterval = %s, want 3s", cfg.CleanupInterval)
	}
	if cfg.SnapshotMaxItems != 500 {
		t.Fatalf("SnapshotMaxItems = %d, want 500", cfg.SnapshotMaxItems)
	}
	if cfg.SnapshotRebuild != 4*time.Second {
		t.Fatalf("SnapshotRebuild = %s, want 4s", cfg.SnapshotRebuild)
	}
	if cfg.AbuseMaxContribs != 5 {
		t.Fatalf("AbuseMaxContribs = %d, want 5", cfg.AbuseMaxContribs)
	}
}

func TestLoadInvalidLimits(t *testing.T) {
	tests := []struct {
		name       string
		defaultRaw string
		maxRaw     string
		bodyRaw    string
	}{
		{
			name:       "default is not integer",
			defaultRaw: "abc",
			maxRaw:     "",
		},
		{
			name:       "max is not integer",
			defaultRaw: "",
			maxRaw:     "abc",
		},
		{
			name:       "default is zero",
			defaultRaw: "0",
			maxRaw:     "",
		},
		{
			name:       "max is zero",
			defaultRaw: "",
			maxRaw:     "0",
		},
		{
			name:       "default greater than max",
			defaultRaw: "101",
			maxRaw:     "100",
		},
		{
			name:    "stop-list body is zero",
			bodyRaw: "0",
		},
		{
			name:    "stop-list body is not integer",
			bodyRaw: "abc",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("TOP_DEFAULT_LIMIT", tt.defaultRaw)
			t.Setenv("TOP_MAX_LIMIT", tt.maxRaw)
			t.Setenv("STOP_LIST_MAX_BODY_BYTES", tt.bodyRaw)

			if _, err := Load(); err == nil {
				t.Fatal("Load() error = nil")
			}
		})
	}
}

func TestLoadInvalidKafkaConfig(t *testing.T) {
	tests := []struct {
		name          string
		brokersRaw    string
		topicRaw      string
		groupRaw      string
		setBrokersEnv bool
		setTopicEnv   bool
		setGroupEnv   bool
	}{
		{
			name:          "empty brokers",
			brokersRaw:    " , ",
			setBrokersEnv: true,
		},
		{
			name:        "empty topic",
			topicRaw:    " ",
			setTopicEnv: true,
		},
		{
			name:        "empty group",
			groupRaw:    " ",
			setGroupEnv: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.setBrokersEnv {
				t.Setenv("KAFKA_BROKERS", tt.brokersRaw)
			}
			if tt.setTopicEnv {
				t.Setenv("KAFKA_TOPIC", tt.topicRaw)
			}
			if tt.setGroupEnv {
				t.Setenv("KAFKA_CONSUMER_GROUP", tt.groupRaw)
			}

			if _, err := Load(); err == nil {
				t.Fatal("Load() error = nil")
			}
		})
	}
}

func TestLoadInvalidRedisConfig(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
	}{
		{
			name: "db is not integer",
			env:  map[string]string{"REDIS_DB": "abc"},
		},
		{
			name: "db is negative",
			env:  map[string]string{"REDIS_DB": "-1"},
		},
		{
			name: "ttl is not integer",
			env:  map[string]string{"REDIS_SNAPSHOT_TTL_SECONDS": "abc"},
		},
		{
			name: "ttl is zero",
			env:  map[string]string{"REDIS_SNAPSHOT_TTL_SECONDS": "0"},
		},
		{
			name: "max age is not integer",
			env:  map[string]string{"REDIS_SNAPSHOT_MAX_AGE_SECONDS": "abc"},
		},
		{
			name: "max age is zero",
			env:  map[string]string{"REDIS_SNAPSHOT_MAX_AGE_SECONDS": "0"},
		},
		{
			name: "empty key",
			env:  map[string]string{"REDIS_SNAPSHOT_KEY": " "},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for key, value := range tt.env {
				t.Setenv(key, value)
			}

			if _, err := Load(); err == nil {
				t.Fatal("Load() error = nil")
			}
		})
	}
}

func TestLoadInvalidRuntimeConfig(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
	}{
		{
			name: "window is not integer",
			env:  map[string]string{"WINDOW_SIZE_SECONDS": "abc"},
		},
		{
			name: "http read timeout is zero",
			env:  map[string]string{"HTTP_READ_TIMEOUT_SECONDS": "0"},
		},
		{
			name: "http write timeout is not integer",
			env:  map[string]string{"HTTP_WRITE_TIMEOUT_SECONDS": "abc"},
		},
		{
			name: "http idle timeout is negative",
			env:  map[string]string{"HTTP_IDLE_TIMEOUT_SECONDS": "-1"},
		},
		{
			name: "window is zero",
			env:  map[string]string{"WINDOW_SIZE_SECONDS": "0"},
		},
		{
			name: "bucket is greater than window",
			env:  map[string]string{"WINDOW_SIZE_SECONDS": "5", "BUCKET_SIZE_SECONDS": "10"},
		},
		{
			name: "future skew is negative",
			env:  map[string]string{"FUTURE_SKEW_SECONDS": "-1"},
		},
		{
			name: "cleanup is zero",
			env:  map[string]string{"CLEANUP_INTERVAL_SECONDS": "0"},
		},
		{
			name: "snapshot max items is zero",
			env:  map[string]string{"SNAPSHOT_MAX_ITEMS": "0"},
		},
		{
			name: "snapshot rebuild is zero",
			env:  map[string]string{"SNAPSHOT_REBUILD_INTERVAL_SECONDS": "0"},
		},
		{
			name: "abuse max contributions is zero",
			env:  map[string]string{"ABUSE_MAX_CONTRIBUTIONS": "0"},
		},
		{
			name: "abuse max contributions is not integer",
			env:  map[string]string{"ABUSE_MAX_CONTRIBUTIONS": "abc"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for key, value := range tt.env {
				t.Setenv(key, value)
			}

			if _, err := Load(); err == nil {
				t.Fatal("Load() error = nil")
			}
		})
	}
}
