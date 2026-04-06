package delivery

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/webhookservice/internal/model"
	"github.com/webhookservice/internal/store"
)

func setupWorkerTest(t *testing.T, handler http.HandlerFunc) (*store.MockStore, *WorkerPool, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	mockStore := store.NewMockStore()
	engine := NewEngine(5 * time.Second)
	pool := NewWorkerPool(mockStore, engine, 100, 3)

	return mockStore, pool, server
}

func TestWorkerPool_SuccessfulDelivery(t *testing.T) {
	var delivered atomic.Int32
	mockStore, pool, server := setupWorkerTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		delivered.Add(1)
		w.WriteHeader(http.StatusOK)
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wh, _ := mockStore.CreateWebhook(ctx, model.CreateWebhookRequest{
		URL:        server.URL,
		Secret:     "secret",
		EventTypes: []string{"push"},
	})

	event, _, _ := mockStore.CreateEvent(ctx, model.IngestEventRequest{
		IdempotencyKey: "key-1",
		EventType:      "push",
		Payload:        json.RawMessage(`{"ref":"main"}`),
	})

	d, err := mockStore.CreateDelivery(ctx, event.ID, wh.ID, 3)
	require.NoError(t, err)
	require.NotNil(t, d)

	pool.Start(ctx, 2)

	pool.Enqueue(d.ID)

	time.Sleep(500 * time.Millisecond)
	cancel()
	pool.Stop()

	assert.Equal(t, int32(1), delivered.Load())
	delivery := mockStore.GetDelivery(d.ID)
	assert.Equal(t, model.StatusSucceeded, delivery.Status)
}

func TestWorkerPool_FailedDelivery_SchedulesRetry(t *testing.T) {
	mockStore, pool, server := setupWorkerTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wh, _ := mockStore.CreateWebhook(ctx, model.CreateWebhookRequest{
		URL:        server.URL,
		Secret:     "secret",
		EventTypes: []string{"push"},
	})

	event, _, _ := mockStore.CreateEvent(ctx, model.IngestEventRequest{
		IdempotencyKey: "key-fail",
		EventType:      "push",
		Payload:        json.RawMessage(`{}`),
	})

	d, _ := mockStore.CreateDelivery(ctx, event.ID, wh.ID, 3)

	pool.Start(ctx, 2)
	pool.Enqueue(d.ID)

	time.Sleep(500 * time.Millisecond)
	cancel()
	pool.Stop()

	delivery := mockStore.GetDelivery(d.ID)
	assert.Equal(t, model.StatusFailed, delivery.Status)
	assert.NotNil(t, delivery.NextRetryAt, "should have a next_retry_at set")
}

func TestWorkerPool_ConcurrentDeliveries(t *testing.T) {
	var delivered atomic.Int32
	mockStore, pool, server := setupWorkerTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		delivered.Add(1)
		w.WriteHeader(http.StatusOK)
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wh, _ := mockStore.CreateWebhook(ctx, model.CreateWebhookRequest{
		URL:        server.URL,
		Secret:     "secret",
		EventTypes: []string{"push"},
	})

	pool.Start(ctx, 8)

	const numEvents = 50
	for i := 0; i < numEvents; i++ {
		event, _, _ := mockStore.CreateEvent(ctx, model.IngestEventRequest{
			IdempotencyKey: fmt.Sprintf("concurrent-%d", i),
			EventType:      "push",
			Payload:        json.RawMessage(`{"n":` + fmt.Sprintf("%d", i) + `}`),
		})
		d, _ := mockStore.CreateDelivery(ctx, event.ID, wh.ID, 3)
		pool.Enqueue(d.ID)
	}

	time.Sleep(2 * time.Second)
	cancel()
	pool.Stop()

	assert.Equal(t, int32(numEvents), delivered.Load())
}

func TestWorkerPool_InactiveWebhook_Skipped(t *testing.T) {
	var delivered atomic.Int32
	mockStore, pool, server := setupWorkerTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		delivered.Add(1)
		w.WriteHeader(http.StatusOK)
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wh, _ := mockStore.CreateWebhook(ctx, model.CreateWebhookRequest{
		URL:        server.URL,
		Secret:     "secret",
		EventTypes: []string{"push"},
	})
	_ = mockStore.DeactivateWebhook(ctx, wh.ID)

	event, _, _ := mockStore.CreateEvent(ctx, model.IngestEventRequest{
		IdempotencyKey: "inactive-test",
		EventType:      "push",
		Payload:        json.RawMessage(`{}`),
	})
	d, _ := mockStore.CreateDelivery(ctx, event.ID, wh.ID, 3)

	pool.Start(ctx, 2)
	pool.Enqueue(d.ID)

	time.Sleep(500 * time.Millisecond)
	cancel()
	pool.Stop()

	assert.Equal(t, int32(0), delivered.Load())
}

func TestWorkerPool_Backpressure(t *testing.T) {
	mockStore := store.NewMockStore()
	engine := NewEngine(5 * time.Second)
	pool := NewWorkerPool(mockStore, engine, 5, 3) // buffer of 5

	for i := 0; i < 5; i++ {
		ok := pool.TryEnqueue(fmt.Sprintf("id-%d", i))
		assert.True(t, ok, "should succeed for item %d", i)
	}

	ok := pool.TryEnqueue("overflow")
	assert.False(t, ok, "should fail when buffer full")

	assert.Equal(t, 5, pool.QueueLen())
}
