package delivery

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/webhookservice/internal/metrics"
	"github.com/webhookservice/internal/model"
	"github.com/webhookservice/internal/store"
)

// WorkerPool manages concurrent webhook delivery workers.
type WorkerPool struct {
	store      store.Store
	engine     *Engine
	queue      chan string
	maxRetries int
	wg         sync.WaitGroup
}

func NewWorkerPool(s store.Store, eng *Engine, bufferSize, maxRetries int) *WorkerPool {
	return &WorkerPool{
		store:      s,
		engine:     eng,
		queue:      make(chan string, bufferSize),
		maxRetries: maxRetries,
	}
}

// Enqueue adds a delivery ID to the work queue. Blocks if the channel is full (backpressure).
func (wp *WorkerPool) Enqueue(deliveryID string) {
	wp.queue <- deliveryID
	metrics.ChannelDepth.Set(float64(len(wp.queue)))
}

// TryEnqueue attempts to enqueue without blocking. Returns false if the queue is full.
func (wp *WorkerPool) TryEnqueue(deliveryID string) bool {
	select {
	case wp.queue <- deliveryID:
		metrics.ChannelDepth.Set(float64(len(wp.queue)))
		return true
	default:
		return false
	}
}

// Start launches n worker goroutines that process deliveries from the queue.
func (wp *WorkerPool) Start(ctx context.Context, n int) {
	metrics.WorkerPoolSize.Set(float64(n))
	for i := 0; i < n; i++ {
		wp.wg.Add(1)
		go wp.worker(ctx, i)
	}
	slog.Info("worker pool started", "workers", n, "buffer_size", cap(wp.queue))
}

// Stop waits for all in-flight workers to finish.
func (wp *WorkerPool) Stop() {
	close(wp.queue)
	wp.wg.Wait()
	slog.Info("worker pool stopped")
}

func (wp *WorkerPool) worker(ctx context.Context, id int) {
	defer wp.wg.Done()
	for deliveryID := range wp.queue {
		metrics.ChannelDepth.Set(float64(len(wp.queue)))
		wp.processDelivery(ctx, deliveryID)
	}
	slog.Debug("worker exiting", "worker_id", id)
}

func (wp *WorkerPool) processDelivery(ctx context.Context, deliveryID string) {
	delivery, webhook, event, err := wp.store.ClaimDelivery(ctx, deliveryID)
	if err != nil {
		slog.Warn("failed to claim delivery", "delivery_id", deliveryID, "error", err)
		return
	}

	if !webhook.Active {
		slog.Info("skipping delivery to inactive webhook", "delivery_id", deliveryID, "webhook_id", webhook.ID)
		_ = wp.store.MarkDeliveryFailed(ctx, deliveryID, nil)
		metrics.DeliveriesAttempted.WithLabelValues("skipped").Inc()
		return
	}

	result := wp.engine.Deliver(ctx, webhook, event, deliveryID)

	attempt := model.DeliveryAttempt{
		DeliveryID:   deliveryID,
		AttemptNum:   delivery.AttemptCount,
		StatusCode:   &result.StatusCode,
		ResponseBody: result.ResponseBody,
		Error:        result.Error,
		LatencyMs:    result.LatencyMs,
	}
	if result.StatusCode == 0 {
		attempt.StatusCode = nil
	}
	if err := wp.store.RecordAttempt(ctx, attempt); err != nil {
		slog.Error("failed to record attempt", "delivery_id", deliveryID, "error", err)
	}

	isOK := result.StatusCode >= http.StatusOK && result.StatusCode < http.StatusMultipleChoices

	if !result.ShouldRetry || isOK {
		if result.Error == "" && isOK {
			_ = wp.store.MarkDeliverySucceeded(ctx, deliveryID)
			metrics.DeliveriesAttempted.WithLabelValues("succeeded").Inc()
			slog.Info("delivery succeeded", "delivery_id", deliveryID, "status_code", result.StatusCode, "latency_ms", result.LatencyMs)
		} else {
			_ = wp.store.MarkDeliveryFailed(ctx, deliveryID, nil)
			metrics.DeliveriesAttempted.WithLabelValues("permanent_failure").Inc()
			slog.Warn("delivery permanently failed", "delivery_id", deliveryID, "status_code", result.StatusCode, "error", result.Error)
		}
		return
	}

	if delivery.AttemptCount >= delivery.MaxRetries {
		_ = wp.store.MarkDeliveryFailed(ctx, deliveryID, nil)
		metrics.DeliveriesAttempted.WithLabelValues("exhausted").Inc()
		slog.Warn("delivery retries exhausted", "delivery_id", deliveryID, "attempts", delivery.AttemptCount)
		return
	}

	nextRetry := ComputeNextRetry(delivery.AttemptCount)
	retryStr := nextRetry.Format(time.RFC3339)
	_ = wp.store.MarkDeliveryFailed(ctx, deliveryID, &retryStr)
	metrics.DeliveriesAttempted.WithLabelValues("retryable_failure").Inc()
	slog.Info("delivery scheduled for retry", "delivery_id", deliveryID, "attempt", delivery.AttemptCount, "next_retry_at", retryStr)
}

// QueueLen returns the current number of items in the delivery channel.
func (wp *WorkerPool) QueueLen() int {
	return len(wp.queue)
}

// FormatRetryTime is a helper to format next retry for DB storage.
func FormatRetryTime(t time.Time) *string {
	s := t.Format(time.RFC3339)
	return &s
}

func isSuccess(result DeliveryResult) bool {
	return result.StatusCode >= 200 && result.StatusCode < 300 && result.Error == ""
}

func isPermanentFailure(result DeliveryResult) bool {
	return !result.ShouldRetry && !isSuccess(result)
}

func formatFailureReason(result DeliveryResult) string {
	if result.Error != "" {
		return result.Error
	}
	return fmt.Sprintf("HTTP %d", result.StatusCode)
}
