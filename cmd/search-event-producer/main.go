package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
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
	query := flag.String("query", "iphone 15", "search query")
	userID := flag.String("user-id", "", "user id")
	sessionID := flag.String("session-id", "local-session", "session id")
	ipHash := flag.String("ip-hash", "", "IP hash")
	userAgentHash := flag.String("user-agent-hash", "", "user agent hash")
	count := flag.Int("count", 1, "number of events to send")
	interval := flag.Duration("interval", 0, "delay between events")
	flag.Parse()

	if *count <= 0 {
		logger.Error("count must be positive")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	producer, err := kafkaproducer.New(kafkaproducer.Config{
		Brokers: splitCSV(*brokers),
		Topic:   *topic,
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

	for i := 0; i < *count; i++ {
		event := kafkaproducer.SearchEvent{
			EventID:       fmt.Sprintf("local-%d-%d", time.Now().UnixNano(), i),
			Query:         *query,
			UserID:        *userID,
			SessionID:     *sessionID,
			IPHash:        *ipHash,
			UserAgentHash: *userAgentHash,
			Timestamp:     time.Now().UTC(),
		}

		if err := producer.Send(ctx, event); err != nil {
			logger.Error("send event", slog.String("error", err.Error()))
			os.Exit(1)
		}

		logger.Info("event sent",
			slog.String("topic", *topic),
			slog.String("query", event.Query),
			slog.String("event_id", event.EventID),
		)

		if *interval > 0 && i < *count-1 {
			timer := time.NewTimer(*interval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}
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
