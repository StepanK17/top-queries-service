package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/StepanK17/top-queries-service/internal/config"
	"github.com/StepanK17/top-queries-service/internal/kafkaproducer"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg, err := config.Load()
	if err != nil {
		logger.Error("load config", slog.String("error", err.Error()))
		os.Exit(1)
	}

	brokers := flag.String("brokers", strings.Join(cfg.KafkaBrokers, ","), "comma-separated Kafka brokers")
	topic := flag.String("topic", cfg.KafkaTopic, "Kafka topic")
	total := flag.Int("total", 10000, "total events to send")
	rps := flag.Int("rps", 1000, "target events per second")
	batchSize := flag.Int("batch-size", 100, "events per Kafka write")
	cardinality := flag.Int("cardinality", 100, "number of distinct generated queries")
	sources := flag.Int("sources", 10000, "number of distinct sessions")
	hotRatio := flag.Float64("hot-ratio", 0.8, "probability of choosing hot queries")
	hotQueries := flag.Int("hot-queries", 10, "number of hot queries")
	flag.Parse()

	if *total <= 0 || *rps <= 0 || *batchSize <= 0 || *cardinality <= 0 || *sources <= 0 {
		logger.Error("total, rps, batch-size, cardinality and sources must be positive")
		os.Exit(1)
	}
	if *hotRatio < 0 || *hotRatio > 1 {
		logger.Error("hot-ratio must be between 0 and 1")
		os.Exit(1)
	}
	if *hotQueries <= 0 || *hotQueries > *cardinality {
		logger.Error("hot-queries must be between 1 and cardinality")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	producer, err := kafkaproducer.New(kafkaproducer.Config{
		Brokers:      splitCSV(*brokers),
		Topic:        *topic,
		BatchSize:    *batchSize,
		BatchTimeout: 10 * time.Millisecond,
	})
	if err != nil {
		logger.Error("create producer", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer func() {
		if err := producer.Close(); err != nil {
			logger.Error("close producer", slog.String("error", err.Error()))
		}
	}()

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	queries := buildQueries(*cardinality)
	startedAt := time.Now()
	var sent int64
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				current := atomic.LoadInt64(&sent)
				elapsed := time.Since(startedAt).Seconds()
				logger.Info("load progress",
					slog.Int64("sent", current),
					slog.Float64("avg_rps", float64(current)/elapsed),
				)
			}
		}
	}()

	batchInterval := time.Duration(float64(time.Second) * float64(*batchSize) / float64(*rps))
	if batchInterval <= 0 {
		batchInterval = time.Nanosecond
	}
	limiter := time.NewTicker(batchInterval)
	defer limiter.Stop()

	for atomic.LoadInt64(&sent) < int64(*total) {
		select {
		case <-ctx.Done():
			return
		case <-limiter.C:
		}

		remaining := *total - int(atomic.LoadInt64(&sent))
		size := min(*batchSize, remaining)
		events := make([]kafkaproducer.SearchEvent, 0, size)
		now := time.Now().UTC()
		for range size {
			next := atomic.LoadInt64(&sent) + int64(len(events))
			events = append(events, kafkaproducer.SearchEvent{
				EventID:   fmt.Sprintf("load-%d-%d", startedAt.UnixNano(), next),
				Query:     pickQuery(rng, queries, *hotQueries, *hotRatio),
				SessionID: fmt.Sprintf("load-session-%d", rng.Intn(*sources)),
				Timestamp: now,
			})
		}

		if err := producer.SendBatch(ctx, events); err != nil {
			logger.Error("send batch", slog.String("error", err.Error()))
			os.Exit(1)
		}
		atomic.AddInt64(&sent, int64(size))
	}

	elapsed := time.Since(startedAt)
	logger.Info("load finished",
		slog.Int64("sent", atomic.LoadInt64(&sent)),
		slog.Duration("duration", elapsed),
		slog.Float64("avg_rps", float64(atomic.LoadInt64(&sent))/elapsed.Seconds()),
	)
}

func buildQueries(cardinality int) []string {
	queries := make([]string, cardinality)
	for i := range cardinality {
		queries[i] = fmt.Sprintf("load query %04d", i)
	}
	return queries
}

func pickQuery(rng *rand.Rand, queries []string, hotQueries int, hotRatio float64) string {
	if rng.Float64() < hotRatio {
		return queries[rng.Intn(hotQueries)]
	}
	return queries[rng.Intn(len(queries))]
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
