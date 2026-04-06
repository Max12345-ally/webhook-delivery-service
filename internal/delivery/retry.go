package delivery

import (
	"context"
	"log/slog"
	"math"
	"math/rand"
	"time"

	"github.com/webhookservice/internal/metrics"
	"github.com/webhookservice/internal/store"
)

// Backoff intervals for each retry attempt.
var backoffSchedule = []time.Duration{
	10 * time.Second,
	30 * time.Second,
	1 * time.Minute,
	5 * time.Minute,
	15 * time.Minute,
	1 * time.Hour,
}

// ComputeNextRetry returns the absolute time for the next retry attempt,
// using exponential backoff with jitter.
func ComputeNextRetry(attemptCount int) time.Time {
	idx := attemptCount - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(backoffSchedule) {
		idx = len(backoffSchedule) - 1
	}
	base := backoffSchedule[idx]
	jitter := time.Duration(rand.Float64() * float64(base) * 0.2)
	return time.Now().Add(base + jitter)
}

// BackoffDuration returns the backoff duration for a given attempt number (useful for testing).
func BackoffDuration(attemptCount int) time.Duration {
	idx := attemptCount - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(backoffSchedule) {
		idx = len(backoffSchedule) - 1
	}
	return backoffSchedule[idx]
}

// ExponentialBackoff computes a backoff with jitter using the formula:
// min(base * 2^attempt, maxBackoff) + random jitter
func ExponentialBackoff(attempt int, base, maxBackoff time.Duration) time.Duration {
	exp := math.Pow(2, float64(attempt))
	backoff := time.Duration(float64(base) * exp)
	if backoff > maxBackoff {
		backoff = maxBackoff
	}
	jitter := time.Duration(rand.Float64() * float64(backoff) * 0.2)
	return backoff + jitter
}

// RetryScheduler polls the database for failed deliveries that are ready for retry.
type RetryScheduler struct {
	store    store.Store
	pool     *WorkerPool
	interval time.Duration
	limit    int
}

func NewRetryScheduler(s store.Store, pool *WorkerPool, interval time.Duration) *RetryScheduler {
	return &RetryScheduler{
		store:    s,
		pool:     pool,
		interval: interval,
		limit:    500,
	}
}

// Start begins the retry polling loop. Blocks until context is cancelled.
func (rs *RetryScheduler) Start(ctx context.Context) {
	slog.Info("retry scheduler started", "interval", rs.interval, "batch_limit", rs.limit)
	ticker := time.NewTicker(rs.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.Info("retry scheduler stopping")
			return
		case <-ticker.C:
			rs.poll(ctx)
		}
	}
}

func (rs *RetryScheduler) poll(ctx context.Context) {
	ids, err := rs.store.FetchRetryableDeliveries(ctx, rs.limit)
	if err != nil {
		slog.Error("retry poll failed", "error", err)
		return
	}

	if len(ids) > 0 {
		slog.Info("retrying deliveries", "count", len(ids))
		metrics.RetryQueueDepth.Set(float64(len(ids)))
	}

	for _, id := range ids {
		if !rs.pool.TryEnqueue(id) {
			slog.Warn("retry enqueue failed, queue full", "delivery_id", id)
		}
	}
}
