package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/webhookservice/internal/delivery"
	"github.com/webhookservice/internal/model"
	"github.com/webhookservice/internal/store"
)

func setupTestRouter(t *testing.T) (*store.MockStore, http.Handler) {
	t.Helper()
	mockStore := store.NewMockStore()
	engine := delivery.NewEngine(5 * time.Second)
	pool := delivery.NewWorkerPool(mockStore, engine, 1000, 3)
	handlers := NewHandlers(mockStore, pool, 3)
	router := NewRouter(handlers, mockStore)
	return mockStore, router
}

func TestCreateWebhook_Success(t *testing.T) {
	_, router := setupTestRouter(t)

	body := `{"url":"https://example.com/hook","secret":"my-secret-key-1234","event_types":["push","pull_request"]}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusCreated, w.Code)

	var webhook model.Webhook
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &webhook))
	assert.Equal(t, "https://example.com/hook", webhook.URL)
	assert.Equal(t, []string{"push", "pull_request"}, webhook.EventTypes)
	assert.True(t, webhook.Active)
	assert.NotEmpty(t, webhook.ID)
}

func TestCreateWebhook_Validation(t *testing.T) {
	_, router := setupTestRouter(t)

	tests := []struct {
		name string
		body string
	}{
		{"missing url", `{"secret":"abcdefghijklmnop","event_types":["push"]}`},
		{"missing secret", `{"url":"https://example.com","event_types":["push"]}`},
		{"short secret", `{"url":"https://example.com","secret":"short","event_types":["push"]}`},
		{"invalid scheme", `{"url":"ftp://example.com","secret":"abcdefghijklmnop","event_types":["push"]}`},
		{"localhost", `{"url":"http://localhost/hook","secret":"abcdefghijklmnop","event_types":["push"]}`},
		{"loopback ipv4", `{"url":"https://127.0.0.1/hook","secret":"abcdefghijklmnop","event_types":["push"]}`},
		{"private 10.x", `{"url":"https://10.0.0.1/hook","secret":"abcdefghijklmnop","event_types":["push"]}`},
		{"private 172.16.x", `{"url":"https://172.16.5.4/hook","secret":"abcdefghijklmnop","event_types":["push"]}`},
		{"private 192.168.x", `{"url":"https://192.168.1.1/hook","secret":"abcdefghijklmnop","event_types":["push"]}`},
		{"link-local", `{"url":"https://169.254.1.1/hook","secret":"abcdefghijklmnop","event_types":["push"]}`},
		{"no host", `{"url":"https:///no-host","secret":"abcdefghijklmnop","event_types":["push"]}`},
		{"ipv6 loopback", `{"url":"https://[::1]/hook","secret":"abcdefghijklmnop","event_types":["push"]}`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks", bytes.NewBufferString(tc.body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			assert.Equal(t, http.StatusBadRequest, w.Code)
		})
	}
}

func TestListWebhooks_Empty(t *testing.T) {
	_, router := setupTestRouter(t)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/webhooks", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.JSONEq(t, `[]`, w.Body.String())
}

func TestWebhookLifecycle(t *testing.T) {
	_, router := setupTestRouter(t)

	// Create
	body := `{"url":"https://example.com/hook","secret":"abcdefghijklmnop","event_types":["push"]}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	require.Equal(t, http.StatusCreated, w.Code)

	var created model.Webhook
	json.Unmarshal(w.Body.Bytes(), &created)

	// Get
	req = httptest.NewRequest(http.MethodGet, "/api/v1/webhooks/"+created.ID, nil)
	w = httptest.NewRecorder()
	router.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)

	// Delete (deactivate)
	req = httptest.NewRequest(http.MethodDelete, "/api/v1/webhooks/"+created.ID, nil)
	w = httptest.NewRecorder()
	router.ServeHTTP(w, req)
	assert.Equal(t, http.StatusNoContent, w.Code)

	// Get after deactivation
	req = httptest.NewRequest(http.MethodGet, "/api/v1/webhooks/"+created.ID, nil)
	w = httptest.NewRecorder()
	router.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)
	var deactivated model.Webhook
	json.Unmarshal(w.Body.Bytes(), &deactivated)
	assert.False(t, deactivated.Active)
}

func TestGetWebhook_NotFound(t *testing.T) {
	_, router := setupTestRouter(t)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/webhooks/nonexistent-id", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	assert.Equal(t, http.StatusNotFound, w.Code)
}

func TestIngestEvent_Success(t *testing.T) {
	mockStore, router := setupTestRouter(t)

	// Register a webhook first
	mockStore.CreateWebhook(nil, model.CreateWebhookRequest{
		URL:        "https://example.com/hook",
		Secret:     "s",
		EventTypes: []string{"push"},
	})

	body := `{"idempotency_key":"evt-1","event_type":"push","payload":{"ref":"main"}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusAccepted, w.Code)

	var resp map[string]interface{}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.NotNil(t, resp["event"])
	assert.Equal(t, float64(1), resp["deliveries"])
}

func TestIngestEvent_Idempotency(t *testing.T) {
	mockStore, router := setupTestRouter(t)

	mockStore.CreateWebhook(nil, model.CreateWebhookRequest{
		URL:        "https://example.com/hook",
		Secret:     "s",
		EventTypes: []string{"push"},
	})

	body := `{"idempotency_key":"idempotent-1","event_type":"push","payload":{"ref":"main"}}`

	// First request
	req := httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	assert.Equal(t, http.StatusAccepted, w.Code)

	// Duplicate request with same idempotency key
	req = httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	w = httptest.NewRecorder()
	router.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)

	var resp map[string]interface{}
	json.Unmarshal(w.Body.Bytes(), &resp)
	assert.Equal(t, "event already exists (idempotent)", resp["message"])
}

func TestIngestEvent_Validation(t *testing.T) {
	_, router := setupTestRouter(t)

	tests := []struct {
		name string
		body string
	}{
		{"missing event_type", `{"payload":{"a":1}}`},
		{"missing payload", `{"event_type":"push"}`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewBufferString(tc.body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			assert.Equal(t, http.StatusBadRequest, w.Code)
		})
	}
}

func TestIngestEvent_AutoGeneratesIdempotencyKey(t *testing.T) {
	_, router := setupTestRouter(t)

	body := `{"event_type":"push","payload":{"ref":"main"}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	assert.Equal(t, http.StatusAccepted, w.Code)
}

func TestGetDelivery_NotFound(t *testing.T) {
	_, router := setupTestRouter(t)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/deliveries/nonexistent", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	assert.Equal(t, http.StatusNotFound, w.Code)
}

func TestHealth(t *testing.T) {
	_, router := setupTestRouter(t)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)

	var resp map[string]string
	json.Unmarshal(w.Body.Bytes(), &resp)
	assert.Equal(t, "healthy", resp["status"])
}

func TestFanOut_MultipleWebhooks(t *testing.T) {
	mockStore, router := setupTestRouter(t)

	for i := 0; i < 3; i++ {
		mockStore.CreateWebhook(nil, model.CreateWebhookRequest{
			URL:        "https://example.com/hook" + string(rune('a'+i)),
			Secret:     "s",
			EventTypes: []string{"push"},
		})
	}

	body := `{"idempotency_key":"multi-wh","event_type":"push","payload":{"ref":"main"}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusAccepted, w.Code)

	var resp map[string]interface{}
	json.Unmarshal(w.Body.Bytes(), &resp)
	assert.Equal(t, float64(3), resp["deliveries"])
}

func TestFanOut_EventTypeFiltering(t *testing.T) {
	mockStore, router := setupTestRouter(t)

	mockStore.CreateWebhook(nil, model.CreateWebhookRequest{
		URL:        "https://example.com/push-only",
		Secret:     "s",
		EventTypes: []string{"push"},
	})
	mockStore.CreateWebhook(nil, model.CreateWebhookRequest{
		URL:        "https://example.com/pr-only",
		Secret:     "s",
		EventTypes: []string{"pull_request"},
	})
	mockStore.CreateWebhook(nil, model.CreateWebhookRequest{
		URL:        "https://example.com/catch-all",
		Secret:     "s",
		EventTypes: []string{},
	})

	body := `{"idempotency_key":"filter-test","event_type":"push","payload":{}}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusAccepted, w.Code)

	var resp map[string]interface{}
	json.Unmarshal(w.Body.Bytes(), &resp)
	// push-only + catch-all = 2 deliveries (pr-only is excluded)
	assert.Equal(t, float64(2), resp["deliveries"])
}
