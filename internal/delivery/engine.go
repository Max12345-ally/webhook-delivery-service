package delivery

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/webhookservice/internal/metrics"
	"github.com/webhookservice/internal/model"
)

// DeliveryResult classifies the outcome of an HTTP delivery attempt.
type DeliveryResult struct {
	StatusCode   int
	ResponseBody string
	Error        string
	LatencyMs    int
	ShouldRetry  bool
}

// Engine handles the actual HTTP delivery of webhook payloads.
type Engine struct {
	client *http.Client
}

func NewEngine(timeout time.Duration) *Engine {
	transport := &http.Transport{
		MaxIdleConns:        1000,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
	}
	return &Engine{
		client: &http.Client{
			Timeout:   timeout,
			Transport: transport,
		},
	}
}

// Deliver sends the event payload to the webhook URL with HMAC signing.
func (eng *Engine) Deliver(ctx context.Context, webhook *model.Webhook, event *model.Event, deliveryID string) DeliveryResult {
	body := event.Payload
	start := time.Now()

	signature := SignPayload(webhook.Secret, body, start.Unix())

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, webhook.URL, bytes.NewReader(body))
	if err != nil {
		latency := int(time.Since(start).Milliseconds())
		return DeliveryResult{Error: fmt.Sprintf("build request: %v", err), LatencyMs: latency, ShouldRetry: false}
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "WebhookService/1.0")
	req.Header.Set("X-Webhook-ID", deliveryID)
	req.Header.Set("X-Webhook-Event", event.EventType)
	req.Header.Set("X-Webhook-Signature-256", signature)

	resp, err := eng.client.Do(req)
	latency := int(time.Since(start).Milliseconds())
	metrics.DeliveryLatency.Observe(time.Since(start).Seconds())

	if err != nil {
		slog.Warn("delivery http error", "delivery_id", deliveryID, "url", webhook.URL, "error", err, "latency_ms", latency)
		return DeliveryResult{Error: err.Error(), LatencyMs: latency, ShouldRetry: true}
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	result := DeliveryResult{
		StatusCode:   resp.StatusCode,
		ResponseBody: string(respBody),
		LatencyMs:    latency,
	}

	switch {
	case resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices:
		result.ShouldRetry = false
	case resp.StatusCode == http.StatusTooManyRequests:
		result.ShouldRetry = true
	case resp.StatusCode >= http.StatusBadRequest && resp.StatusCode < http.StatusInternalServerError:
		result.ShouldRetry = false
	default:
		result.ShouldRetry = true
	}

	return result
}

// SignPayload computes the HMAC-SHA256 signature in GitHub-compatible format.
func SignPayload(secret string, payload []byte, timestamp int64) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	sig := hex.EncodeToString(mac.Sum(nil))
	return fmt.Sprintf("t=%d,v1=%s", timestamp, sig)
}

// VerifySignature checks a payload against a signature string.
func VerifySignature(secret string, payload []byte, signature string) bool {
	var ts int64
	var sig string
	_, err := fmt.Sscanf(signature, "t=%d,v1=%s", &ts, &sig)
	if err != nil {
		return false
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	expected := hex.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(sig), []byte(expected))
}
