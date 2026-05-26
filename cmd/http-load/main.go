package main

import (
	"context"
	"flag"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	url := flag.String("url", "http://127.0.0.1:8080/v1/top-queries?limit=10", "URL to request")
	duration := flag.Duration("duration", 30*time.Second, "test duration")
	concurrency := flag.Int("concurrency", 16, "number of concurrent workers")
	timeout := flag.Duration("timeout", 2*time.Second, "HTTP client timeout")
	flag.Parse()

	if *duration <= 0 || *concurrency <= 0 || *timeout <= 0 {
		logger.Error("duration, concurrency and timeout must be positive")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	ctx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()

	client := &http.Client{Timeout: *timeout}
	var okCount atomic.Int64
	var errCount atomic.Int64
	var totalLatencyNs atomic.Int64
	var maxLatencyNs atomic.Int64

	var wg sync.WaitGroup
	wg.Add(*concurrency)
	startedAt := time.Now()
	for range *concurrency {
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}

				start := time.Now()
				if err := request(ctx, client, *url); err != nil {
					errCount.Add(1)
					continue
				}

				latency := time.Since(start)
				okCount.Add(1)
				totalLatencyNs.Add(latency.Nanoseconds())
				updateMax(&maxLatencyNs, latency.Nanoseconds())
			}
		}()
	}

	wg.Wait()

	elapsed := time.Since(startedAt)
	success := okCount.Load()
	errors := errCount.Load()
	avgLatency := time.Duration(0)
	if success > 0 {
		avgLatency = time.Duration(totalLatencyNs.Load() / success)
	}

	logger.Info("http load finished",
		slog.Int64("success", success),
		slog.Int64("errors", errors),
		slog.Duration("duration", elapsed),
		slog.Float64("rps", float64(success)/elapsed.Seconds()),
		slog.Duration("avg_latency", avgLatency),
		slog.Duration("max_latency", time.Duration(maxLatencyNs.Load())),
	)
}

func request(ctx context.Context, client *http.Client, url string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return errUnexpectedStatus(resp.Status)
	}

	return nil
}

type errUnexpectedStatus string

func (e errUnexpectedStatus) Error() string {
	return string(e)
}

func updateMax(current *atomic.Int64, candidate int64) {
	for {
		old := current.Load()
		if candidate <= old {
			return
		}
		if current.CompareAndSwap(old, candidate) {
			return
		}
	}
}
