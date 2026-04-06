package store

import (
	"context"

	"github.com/webhookservice/internal/model"
)

// Store defines the persistence interface for the webhook service.
type Store interface {
	// Webhooks
	CreateWebhook(ctx context.Context, req model.CreateWebhookRequest) (*model.Webhook, error)
	GetWebhook(ctx context.Context, id string) (*model.Webhook, error)
	ListWebhooks(ctx context.Context) ([]model.Webhook, error)
	DeactivateWebhook(ctx context.Context, id string) error
	GetActiveWebhooksForEventType(ctx context.Context, eventType string) ([]model.Webhook, error)

	// Events
	CreateEvent(ctx context.Context, req model.IngestEventRequest) (*model.Event, bool, error)

	// Deliveries
	CreateDelivery(ctx context.Context, eventID, webhookID string, maxRetries int) (*model.Delivery, error)
	ClaimDelivery(ctx context.Context, deliveryID string) (*model.Delivery, *model.Webhook, *model.Event, error)
	MarkDeliverySucceeded(ctx context.Context, deliveryID string) error
	MarkDeliveryFailed(ctx context.Context, deliveryID string, nextRetryAt *string) error
	GetDeliveryWithAttempts(ctx context.Context, deliveryID string) (*model.DeliveryWithAttempts, error)
	ListDeliveriesByWebhook(ctx context.Context, webhookID string) ([]model.Delivery, error)
	FetchRetryableDeliveries(ctx context.Context, limit int) ([]string, error)

	// Delivery Attempts
	RecordAttempt(ctx context.Context, attempt model.DeliveryAttempt) error

	// Health
	Ping(ctx context.Context) error
}
