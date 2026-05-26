package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/StepanK17/top-queries-service/internal/abuse"
	"github.com/StepanK17/top-queries-service/internal/aggregator"
	"github.com/StepanK17/top-queries-service/internal/config"
	"github.com/StepanK17/top-queries-service/internal/dedup"
	"github.com/StepanK17/top-queries-service/internal/httpserver"
	"github.com/StepanK17/top-queries-service/internal/kafkaconsumer"
	"github.com/StepanK17/top-queries-service/internal/metrics"
	"github.com/StepanK17/top-queries-service/internal/policy"
	"github.com/StepanK17/top-queries-service/internal/processor"
	"github.com/StepanK17/top-queries-service/internal/recovery"
	"github.com/StepanK17/top-queries-service/internal/redissnapshot"
	"github.com/StepanK17/top-queries-service/internal/search"
)

type componentError struct {
	name string
	err  error
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg, err := config.Load()
	if err != nil {
		logger.Error("load config", slog.String("error", err.Error()))
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	metricsRegistry := metrics.NewRegistry()

	agg, err := aggregator.New(aggregator.Config{
		WindowSize:      cfg.WindowSize,
		BucketSize:      cfg.BucketSize,
		FutureSkew:      cfg.FutureSkew,
		CleanupInterval: cfg.CleanupInterval,
	})
	if err != nil {
		logger.Error("create aggregator", slog.String("error", err.Error()))
		os.Exit(1)
	}

	abuseDetector, err := abuse.New(abuse.Config{
		WindowSize:       cfg.WindowSize,
		BucketSize:       cfg.BucketSize,
		FutureSkew:       cfg.FutureSkew,
		CleanupInterval:  cfg.CleanupInterval,
		MaxContributions: cfg.AbuseMaxContribs,
	})
	if err != nil {
		logger.Error("create abuse detector", slog.String("error", err.Error()))
		os.Exit(1)
	}

	dedupStore, err := dedup.New(dedup.Config{
		TTL:             agg.WindowSize() + time.Minute,
		BucketSize:      time.Second,
		CleanupInterval: time.Second,
	})
	if err != nil {
		logger.Error("create dedup store", slog.String("error", err.Error()))
		os.Exit(1)
	}

	stopList := policy.NewStopList()
	eventProcessor, err := processor.New(processor.Dependencies{
		Aggregator:    agg,
		QueryPolicy:   stopList,
		AbuseDetector: abuseDetector,
		Deduplicator:  dedupStore,
	}, processor.Config{
		Validation: search.ValidationConfig{
			WindowSize:    cfg.WindowSize,
			MaxFutureSkew: cfg.FutureSkew,
		},
	})
	if err != nil {
		logger.Error("create processor", slog.String("error", err.Error()))
		os.Exit(1)
	}

	snapshotBuilder := aggregator.NewSnapshotBuilder(agg, aggregator.SnapshotConfig{
		MaxItems:        cfg.SnapshotMaxItems,
		RebuildInterval: cfg.SnapshotRebuild,
		QueryPolicy:     stopList.Allow,
		Metrics:         metricsRegistry,
	})

	var recovering atomic.Bool
	recovering.Store(true)
	metricsRegistry.SetRecovering(true)

	redisStore, err := redissnapshot.New(redissnapshot.Config{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
		Key:      cfg.RedisSnapshotKey,
		TTL:      cfg.RedisSnapshotTTL,
		MaxAge:   cfg.RedisSnapshotAge,
	})
	if err != nil {
		logger.Warn("redis snapshot fallback disabled", slog.String("error", err.Error()))
	} else {
		defer redisStore.Close()
	}

	if redisStore != nil {
		fallbackSnapshot, ok, err := redisStore.Load(ctx, time.Now())
		if err != nil {
			metricsRegistry.ObserveRedisSnapshotLoadError()
			logger.Warn("load redis fallback snapshot", slog.String("error", err.Error()))
		}
		if ok {
			snapshotBuilder.Store(fallbackSnapshot)
			logger.Info("redis fallback snapshot loaded",
				slog.Time("generated_at", fallbackSnapshot.GeneratedAt),
				slog.Int("items", len(fallbackSnapshot.Items)),
			)
		} else {
			snapshotBuilder.Rebuild(time.Now(), true, 0)
		}
	} else {
		snapshotBuilder.Rebuild(time.Now(), true, 0)
	}

	readiness := httpserver.NewReadiness()
	router := httpserver.NewRouter(
		logger,
		readiness,
		snapshotBuilder,
		httpserver.TopLimitConfig{
			Default: cfg.TopDefaultLimit,
			Max:     cfg.TopMaxLimit,
		},
		stopList,
		func() {
			snapshotBuilder.Rebuild(time.Now(), recovering.Load(), agg.WindowSize())
		},
		metricsRegistry,
		metricsRegistry,
		cfg.StopListMaxBody,
	)

	server := httpserver.New(cfg.HTTPAddr, router.Handler(), readiness, logger, httpserver.Config{
		ReadTimeout:       cfg.HTTPReadTimeout,
		ReadHeaderTimeout: cfg.HTTPReadTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
	})

	errCh := make(chan componentError, 2)
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- componentError{name: "http server", err: err}
			return
		}
		errCh <- componentError{name: "http server"}
	}()

	go agg.RunCleanup(ctx, time.Now)
	go abuseDetector.RunCleanup(ctx, time.Now)
	go dedupStore.RunCleanup(ctx, time.Now)

	recoveryLog, err := recovery.NewKafkaLog(recovery.KafkaLogConfig{
		Brokers: cfg.KafkaBrokers,
		Topic:   cfg.KafkaTopic,
	})
	if err != nil {
		logger.Error("create recovery log", slog.String("error", err.Error()))
		os.Exit(1)
	}

	recoveryRunner, err := recovery.New(recoveryLog, eventProcessor, recovery.Config{
		WindowSize: agg.WindowSize(),
	})
	if err != nil {
		logger.Error("create recovery runner", slog.String("error", err.Error()))
		os.Exit(1)
	}

	logger.Info("start kafka recovery",
		slog.Duration("window", agg.WindowSize()),
		slog.String("topic", cfg.KafkaTopic),
	)
	recoveryStartedAt := time.Now()
	recoveryResult, err := recoveryRunner.Run(ctx, time.Now())
	if err != nil {
		logger.Error("run kafka recovery", slog.String("error", err.Error()))
		os.Exit(1)
	}
	metricsRegistry.ObserveRecovery(time.Since(recoveryStartedAt), recoveryResult.Accepted, recoveryResult.Dropped, recoveryResult.Retryable)

	offsetCommitter, err := recovery.NewKafkaOffsetCommitter(recovery.KafkaOffsetCommitterConfig{
		Brokers: cfg.KafkaBrokers,
		Topic:   cfg.KafkaTopic,
		GroupID: cfg.KafkaConsumerGroup,
	})
	if err != nil {
		logger.Error("create recovery offset committer", slog.String("error", err.Error()))
		os.Exit(1)
	}
	if err := offsetCommitter.Commit(ctx, recoveryResult.Offsets); err != nil {
		logger.Error("commit recovery offsets", slog.String("error", err.Error()))
		os.Exit(1)
	}
	logger.Info("kafka recovery finished",
		slog.Int("partitions", recoveryResult.Partitions),
		slog.Int64("messages", recoveryResult.Messages),
		slog.Int64("accepted", recoveryResult.Accepted),
		slog.Int64("dropped", recoveryResult.Dropped),
		slog.Int("offsets", len(recoveryResult.Offsets)),
	)

	recovering.Store(false)
	metricsRegistry.SetRecovering(false)
	snapshotBuilder.Rebuild(time.Now(), false, agg.WindowSize())

	kafkaConsumer, err := kafkaconsumer.New(kafkaconsumer.Config{
		Brokers: cfg.KafkaBrokers,
		Topic:   cfg.KafkaTopic,
		GroupID: cfg.KafkaConsumerGroup,
	}, eventProcessor, logger)
	if err != nil {
		logger.Error("create kafka consumer", slog.String("error", err.Error()))
		os.Exit(1)
	}
	kafkaConsumer.SetMetrics(metricsRegistry)

	readiness.SetReady(true)
	go snapshotBuilder.Run(ctx, time.Now, recovering.Load, agg.WindowSize)
	if redisStore != nil {
		go redissnapshot.RunPublisher(ctx, redisStore, snapshotBuilder, time.Second, func(err error) {
			metricsRegistry.ObserveRedisSnapshotSaveError()
			logger.Warn("save redis fallback snapshot", slog.String("error", err.Error()))
		})
	}

	go func() {
		errCh <- componentError{name: "kafka consumer", err: kafkaConsumer.Run(ctx)}
	}()

	var runErr error
	remainingComponents := 2

	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case result := <-errCh:
		remainingComponents--
		if result.err != nil {
			runErr = fmt.Errorf("%s failed: %w", result.name, result.err)
			logger.Error("service component failed",
				slog.String("component", result.name),
				slog.String("error", result.err.Error()),
			)
		} else {
			logger.Info("service component stopped", slog.String("component", result.name))
		}
		stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", slog.String("error", err.Error()))
		os.Exit(1)
	}

	if err := kafkaConsumer.Close(); err != nil {
		logger.Error("close kafka consumer", slog.String("error", err.Error()))
		if runErr == nil {
			runErr = fmt.Errorf("close kafka consumer: %w", err)
		}
	}

	for remainingComponents > 0 {
		select {
		case result := <-errCh:
			remainingComponents--
			if result.err != nil {
				logger.Error("service component stopped with error",
					slog.String("component", result.name),
					slog.String("error", result.err.Error()),
				)
				if runErr == nil {
					runErr = fmt.Errorf("%s failed: %w", result.name, result.err)
				}
			}
		case <-shutdownCtx.Done():
			logger.Error("shutdown timeout", slog.String("error", shutdownCtx.Err().Error()))
			if runErr == nil {
				runErr = shutdownCtx.Err()
			}
			remainingComponents = 0
		}
	}

	if runErr != nil {
		os.Exit(1)
	}

	logger.Info("service stopped")
}
