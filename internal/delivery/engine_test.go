package delivery

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/webhookservice/internal/model"
)

func TestSignPayload(t *testing.T) {
	secret := "test-secret-key"
	payload := []byte(`{"action":"push","repository":"test/repo"}`)
	ts := int64(1700000000)

	sig := SignPayload(secret, payload, ts)

	assert.True(t, strings.HasPrefix(sig, "t=1700000000,v1="))
	assert.Len(t, strings.Split(sig, ","), 2)

	// Same inputs must produce the same output (deterministic)
	sig2 := SignPayload(secret, payload, ts)
	assert.Equal(t, sig, sig2)

	// Different secret must produce a different signature
	sig3 := SignPayload("other-secret", payload, ts)
	assert.NotEqual(t, sig, sig3)

	// Different payload must produce a different signature
	sig4 := SignPayload(secret, []byte(`{"different":"payload"}`), ts)
	assert.NotEqual(t, sig, sig4)
}

func TestVerifySignature(t *testing.T) {
	secret := "verify-secret"
	payload := []byte(`{"test":"data"}`)
	ts := time.Now().Unix()

	sig := SignPayload(secret, payload, ts)

	assert.True(t, VerifySignature(secret, payload, sig))
	assert.False(t, VerifySignature("wrong-secret", payload, sig))
	assert.False(t, VerifySignature(secret, []byte("tampered"), sig))
	assert.False(t, VerifySignature(secret, payload, "invalid-signature"))
}

func TestEngine_Deliver_Success(t *testing.T) {
	var receivedHeaders http.Header
	var receivedBody []byte

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeaders = r.Header
		receivedBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{"ok":true}`)
	}))
	defer server.Close()

	eng := NewEngine(5 * time.Second)
	webhook := &model.Webhook{ID: "wh-1", URL: server.URL, Secret: "my-secret", Active: true}
	event := &model.Event{ID: "ev-1", EventType: "push", Payload: json.RawMessage(`{"ref":"main"}`)}

	result := eng.Deliver(context.Background(), webhook, event, "del-1")

	assert.Equal(t, 200, result.StatusCode)
	assert.False(t, result.ShouldRetry)
	assert.Empty(t, result.Error)
	assert.Greater(t, result.LatencyMs, 0)
	assert.JSONEq(t, `{"ok":true}`, result.ResponseBody)

	assert.Equal(t, "application/json", receivedHeaders.Get("Content-Type"))
	assert.Equal(t, "WebhookService/1.0", receivedHeaders.Get("User-Agent"))
	assert.Equal(t, "del-1", receivedHeaders.Get("X-Webhook-ID"))
	assert.Equal(t, "push", receivedHeaders.Get("X-Webhook-Event"))
	assert.NotEmpty(t, receivedHeaders.Get("X-Webhook-Signature-256"))
	assert.JSONEq(t, `{"ref":"main"}`, string(receivedBody))

	sig := receivedHeaders.Get("X-Webhook-Signature-256")
	assert.True(t, VerifySignature("my-secret", receivedBody, sig))
}

func TestEngine_Deliver_ServerError_ShouldRetry(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, "internal error")
	}))
	defer server.Close()

	eng := NewEngine(5 * time.Second)
	webhook := &model.Webhook{ID: "wh-1", URL: server.URL, Secret: "s", Active: true}
	event := &model.Event{ID: "ev-1", EventType: "push", Payload: json.RawMessage(`{}`)}

	result := eng.Deliver(context.Background(), webhook, event, "del-1")

	assert.Equal(t, 500, result.StatusCode)
	assert.True(t, result.ShouldRetry)
}

func TestEngine_Deliver_ClientError_NoRetry(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()

	eng := NewEngine(5 * time.Second)
	webhook := &model.Webhook{ID: "wh-1", URL: server.URL, Secret: "s", Active: true}
	event := &model.Event{ID: "ev-1", EventType: "push", Payload: json.RawMessage(`{}`)}

	result := eng.Deliver(context.Background(), webhook, event, "del-1")

	assert.Equal(t, 400, result.StatusCode)
	assert.False(t, result.ShouldRetry)
}

func TestEngine_Deliver_429_ShouldRetry(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	eng := NewEngine(5 * time.Second)
	webhook := &model.Webhook{ID: "wh-1", URL: server.URL, Secret: "s", Active: true}
	event := &model.Event{ID: "ev-1", EventType: "push", Payload: json.RawMessage(`{}`)}

	result := eng.Deliver(context.Background(), webhook, event, "del-1")

	assert.Equal(t, 429, result.StatusCode)
	assert.True(t, result.ShouldRetry)
}

func TestEngine_Deliver_Timeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Second)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	eng := NewEngine(100 * time.Millisecond)
	webhook := &model.Webhook{ID: "wh-1", URL: server.URL, Secret: "s", Active: true}
	event := &model.Event{ID: "ev-1", EventType: "push", Payload: json.RawMessage(`{}`)}

	result := eng.Deliver(context.Background(), webhook, event, "del-1")

	assert.NotEmpty(t, result.Error)
	assert.True(t, result.ShouldRetry)
	assert.Equal(t, 0, result.StatusCode)
}

func TestEngine_Deliver_InvalidURL(t *testing.T) {
	eng := NewEngine(5 * time.Second)
	webhook := &model.Webhook{ID: "wh-1", URL: "http://localhost:99999", Secret: "s", Active: true}
	event := &model.Event{ID: "ev-1", EventType: "push", Payload: json.RawMessage(`{}`)}

	result := eng.Deliver(context.Background(), webhook, event, "del-1")

	assert.NotEmpty(t, result.Error)
	assert.True(t, result.ShouldRetry)
}

func TestEngine_Deliver_SignatureVerifiable(t *testing.T) {
	secret := "webhook-secret-abc"
	var capturedBody []byte
	var capturedSig string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedBody, _ = io.ReadAll(r.Body)
		capturedSig = r.Header.Get("X-Webhook-Signature-256")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	eng := NewEngine(5 * time.Second)
	payload := `{"action":"completed","check_suite":{"id":123}}`
	webhook := &model.Webhook{ID: "wh-1", URL: server.URL, Secret: secret, Active: true}
	event := &model.Event{ID: "ev-1", EventType: "check_suite", Payload: json.RawMessage(payload)}

	eng.Deliver(context.Background(), webhook, event, "del-1")

	require.NotEmpty(t, capturedSig)
	assert.True(t, VerifySignature(secret, capturedBody, capturedSig),
		"receiver should be able to verify signature with shared secret")
}
