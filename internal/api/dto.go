package api

import (
	"encoding/json"
	"time"

	"github.com/webhookservice/internal/model"
)

// --- Response DTOs ---

type WebhookResponse struct {
	ID         string   `json:"id"`
	URL        string   `json:"url"`
	EventTypes []string `json:"event_types"`
	Active     bool     `json:"active"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

type EventResponse struct {
	ID             string          `json:"id"`
	IdempotencyKey string          `json:"idempotency_key"`
	EventType      string          `json:"event_type"`
	Payload        json.RawMessage `json:"payload"`
	CreatedAt      time.Time       `json:"created_at"`
}

type DeliveryResponse struct {
	ID           string             `json:"id"`
	EventID      string             `json:"event_id"`
	WebhookID    string             `json:"webhook_id"`
	Status       model.DeliveryStatus `json:"status"`
	AttemptCount int                `json:"attempt_count"`
	MaxRetries   int                `json:"max_retries"`
	NextRetryAt  *time.Time         `json:"next_retry_at,omitempty"`
	CreatedAt    time.Time          `json:"created_at"`
	UpdatedAt    time.Time          `json:"updated_at"`
}

type DeliveryAttemptResponse struct {
	ID           string    `json:"id"`
	DeliveryID   string    `json:"delivery_id"`
	AttemptNum   int       `json:"attempt_num"`
	StatusCode   *int      `json:"status_code,omitempty"`
	ResponseBody string    `json:"response_body,omitempty"`
	Error        string    `json:"error,omitempty"`
	LatencyMs    int       `json:"latency_ms"`
	CreatedAt    time.Time `json:"created_at"`
}

type DeliveryWithAttemptsResponse struct {
	Delivery DeliveryResponse          `json:"delivery"`
	Attempts []DeliveryAttemptResponse `json:"attempts"`
}

type IngestEventResponse struct {
	Event       EventResponse `json:"event"`
	Deliveries  int           `json:"deliveries"`
	DeliveryIDs []string      `json:"delivery_ids"`
}

type IdempotentEventResponse struct {
	Event   EventResponse `json:"event"`
	Message string        `json:"message"`
}

// --- Mappers ---

func toWebhookResponse(w *model.Webhook) WebhookResponse {
	return WebhookResponse{
		ID:         w.ID,
		URL:        w.URL,
		EventTypes: w.EventTypes,
		Active:     w.Active,
		CreatedAt:  w.CreatedAt,
		UpdatedAt:  w.UpdatedAt,
	}
}

func toWebhookListResponse(webhooks []model.Webhook) []WebhookResponse {
	out := make([]WebhookResponse, len(webhooks))
	for i := range webhooks {
		out[i] = toWebhookResponse(&webhooks[i])
	}
	return out
}

func toEventResponse(e *model.Event) EventResponse {
	return EventResponse{
		ID:             e.ID,
		IdempotencyKey: e.IdempotencyKey,
		EventType:      e.EventType,
		Payload:        e.Payload,
		CreatedAt:      e.CreatedAt,
	}
}

func toDeliveryResponse(d *model.Delivery) DeliveryResponse {
	return DeliveryResponse{
		ID:           d.ID,
		EventID:      d.EventID,
		WebhookID:    d.WebhookID,
		Status:       d.Status,
		AttemptCount: d.AttemptCount,
		MaxRetries:   d.MaxRetries,
		NextRetryAt:  d.NextRetryAt,
		CreatedAt:    d.CreatedAt,
		UpdatedAt:    d.UpdatedAt,
	}
}

func toDeliveryListResponse(deliveries []model.Delivery) []DeliveryResponse {
	out := make([]DeliveryResponse, len(deliveries))
	for i := range deliveries {
		out[i] = toDeliveryResponse(&deliveries[i])
	}
	return out
}

func toDeliveryAttemptResponse(a *model.DeliveryAttempt) DeliveryAttemptResponse {
	return DeliveryAttemptResponse{
		ID:           a.ID,
		DeliveryID:   a.DeliveryID,
		AttemptNum:   a.AttemptNum,
		StatusCode:   a.StatusCode,
		ResponseBody: a.ResponseBody,
		Error:        a.Error,
		LatencyMs:    a.LatencyMs,
		CreatedAt:    a.CreatedAt,
	}
}

func toDeliveryWithAttemptsResponse(dwa *model.DeliveryWithAttempts) DeliveryWithAttemptsResponse {
	attempts := make([]DeliveryAttemptResponse, len(dwa.Attempts))
	for i := range dwa.Attempts {
		attempts[i] = toDeliveryAttemptResponse(&dwa.Attempts[i])
	}
	return DeliveryWithAttemptsResponse{
		Delivery: toDeliveryResponse(&dwa.Delivery),
		Attempts: attempts,
	}
}
