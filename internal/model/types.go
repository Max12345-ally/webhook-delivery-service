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

type Webhook struct {
	ID         string
	URL        string
	Secret     string
	EventTypes []string
	Active     bool
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

type Event struct {
	ID             string
	IdempotencyKey string
	EventType      string
	Payload        json.RawMessage
	CreatedAt      time.Time
}

type Delivery struct {
	ID           string
	EventID      string
	WebhookID    string
	Status       DeliveryStatus
	AttemptCount int
	MaxRetries   int
	NextRetryAt  *time.Time
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type DeliveryAttempt struct {
	ID           string
	DeliveryID   string
	AttemptNum   int
	StatusCode   *int
	ResponseBody string
	Error        string
	LatencyMs    int
	CreatedAt    time.Time
}

type DeliveryWithAttempts struct {
	Delivery Delivery
	Attempts []DeliveryAttempt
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
