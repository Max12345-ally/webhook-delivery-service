package model

import (
	"encoding/json"
	"time"
)

type DeliveryStatus string

const (
	StatusPending    DeliveryStatus = "pending"
	StatusDelivering DeliveryStatus = "delivering"
	StatusSucceeded  DeliveryStatus = "succeeded"
	StatusFailed     DeliveryStatus = "failed"
)

// Webhook represents a registered webhook endpoint.
type Webhook struct {
	ID         string    `json:"id"`
	URL        string    `json:"url"`
	Secret     string    `json:"-"`
	EventTypes []string  `json:"event_types"`
	Active     bool      `json:"active"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// Event represents an ingested event.
type Event struct {
	ID             string          `json:"id"`
	IdempotencyKey string          `json:"idempotency_key"`
	EventType      string          `json:"event_type"`
	Payload        json.RawMessage `json:"payload"`
	CreatedAt      time.Time       `json:"created_at"`
}

// Delivery tracks a single event-to-webhook delivery.
type Delivery struct {
	ID           string         `json:"id"`
	EventID      string         `json:"event_id"`
	WebhookID    string         `json:"webhook_id"`
	Status       DeliveryStatus `json:"status"`
	AttemptCount int            `json:"attempt_count"`
	MaxRetries   int            `json:"max_retries"`
	NextRetryAt  *time.Time     `json:"next_retry_at,omitempty"`
	CreatedAt    time.Time      `json:"created_at"`
	UpdatedAt    time.Time      `json:"updated_at"`
}

// DeliveryAttempt is an append-only log entry for a single delivery try.
type DeliveryAttempt struct {
	ID           string `json:"id"`
	DeliveryID   string `json:"delivery_id"`
	AttemptNum   int    `json:"attempt_num"`
	StatusCode   *int   `json:"status_code,omitempty"`
	ResponseBody string `json:"response_body,omitempty"`
	Error        string `json:"error,omitempty"`
	LatencyMs    int    `json:"latency_ms"`
	CreatedAt    time.Time `json:"created_at"`
}

// DeliveryWithAttempts bundles a delivery with its attempt history.
type DeliveryWithAttempts struct {
	Delivery Delivery          `json:"delivery"`
	Attempts []DeliveryAttempt `json:"attempts"`
}

// --- Request DTOs ---

type CreateWebhookRequest struct {
	URL        string   `json:"url"`
	Secret     string   `json:"secret"`
	EventTypes []string `json:"event_types"`
}

type IngestEventRequest struct {
	IdempotencyKey string          `json:"idempotency_key"`
	EventType      string          `json:"event_type"`
	Payload        json.RawMessage `json:"payload"`
}
