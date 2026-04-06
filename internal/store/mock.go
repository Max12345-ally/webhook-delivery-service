package store

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/webhookservice/internal/model"
)

// MockStore is a thread-safe in-memory implementation of Store for testing.
type MockStore struct {
	mu               sync.RWMutex
	webhooks         map[string]*model.Webhook
	events           map[string]*model.Event
	eventsByKey      map[string]string
	deliveries       map[string]*model.Delivery
	deliveryAttempts map[string][]model.DeliveryAttempt
}

func NewMockStore() *MockStore {
	return &MockStore{
		webhooks:         make(map[string]*model.Webhook),
		events:           make(map[string]*model.Event),
		eventsByKey:      make(map[string]string),
		deliveries:       make(map[string]*model.Delivery),
		deliveryAttempts: make(map[string][]model.DeliveryAttempt),
	}
}

func (m *MockStore) Ping(_ context.Context) error { return nil }

func (m *MockStore) CreateWebhook(_ context.Context, req model.CreateWebhookRequest) (*model.Webhook, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w := &model.Webhook{
		ID:         uuid.New().String(),
		URL:        req.URL,
		Secret:     req.Secret,
		EventTypes: req.EventTypes,
		Active:     true,
		CreatedAt:  time.Now(),
		UpdatedAt:  time.Now(),
	}
	m.webhooks[w.ID] = w
	return w, nil
}

func (m *MockStore) GetWebhook(_ context.Context, id string) (*model.Webhook, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	w, ok := m.webhooks[id]
	if !ok {
		return nil, ErrNotFound
	}
	return w, nil
}

func (m *MockStore) ListWebhooks(_ context.Context) ([]model.Webhook, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var result []model.Webhook
	for _, w := range m.webhooks {
		result = append(result, *w)
	}
	return result, nil
}

func (m *MockStore) DeactivateWebhook(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	w, ok := m.webhooks[id]
	if !ok {
		return ErrNotFound
	}
	w.Active = false
	w.UpdatedAt = time.Now()
	return nil
}

func (m *MockStore) GetActiveWebhooksForEventType(_ context.Context, eventType string) ([]model.Webhook, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var result []model.Webhook
	for _, w := range m.webhooks {
		if !w.Active {
			continue
		}
		if len(w.EventTypes) == 0 {
			result = append(result, *w)
			continue
		}
		for _, et := range w.EventTypes {
			if et == eventType {
				result = append(result, *w)
				break
			}
		}
	}
	return result, nil
}

func (m *MockStore) CreateEvent(_ context.Context, req model.IngestEventRequest) (*model.Event, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if existingID, ok := m.eventsByKey[req.IdempotencyKey]; ok {
		return m.events[existingID], true, nil
	}

	payload, _ := json.Marshal(req.Payload)
	e := &model.Event{
		ID:             uuid.New().String(),
		IdempotencyKey: req.IdempotencyKey,
		EventType:      req.EventType,
		Payload:        payload,
		CreatedAt:      time.Now(),
	}
	m.events[e.ID] = e
	m.eventsByKey[req.IdempotencyKey] = e.ID
	return e, false, nil
}

func (m *MockStore) CreateDelivery(_ context.Context, eventID, webhookID string, maxRetries int) (*model.Delivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	key := eventID + ":" + webhookID
	for _, d := range m.deliveries {
		if d.EventID+":"+d.WebhookID == key {
			return nil, nil
		}
	}

	d := &model.Delivery{
		ID:           uuid.New().String(),
		EventID:      eventID,
		WebhookID:    webhookID,
		Status:       model.StatusPending,
		AttemptCount: 0,
		MaxRetries:   maxRetries,
		CreatedAt:    time.Now(),
		UpdatedAt:    time.Now(),
	}
	m.deliveries[d.ID] = d
	return d, nil
}

func (m *MockStore) ClaimDelivery(_ context.Context, deliveryID string) (*model.Delivery, *model.Webhook, *model.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	d, ok := m.deliveries[deliveryID]
	if !ok || (d.Status != model.StatusPending && d.Status != model.StatusFailed) {
		return nil, nil, nil, ErrNotFound
	}

	d.Status = model.StatusDelivering
	d.AttemptCount++
	d.UpdatedAt = time.Now()

	w := m.webhooks[d.WebhookID]
	e := m.events[d.EventID]
	return d, w, e, nil
}

func (m *MockStore) MarkDeliverySucceeded(_ context.Context, deliveryID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := m.deliveries[deliveryID]
	if d != nil {
		d.Status = model.StatusSucceeded
		d.NextRetryAt = nil
		d.UpdatedAt = time.Now()
	}
	return nil
}

func (m *MockStore) MarkDeliveryFailed(_ context.Context, deliveryID string, nextRetryAt *string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := m.deliveries[deliveryID]
	if d != nil {
		d.Status = model.StatusFailed
		if nextRetryAt != nil {
			t, _ := time.Parse(time.RFC3339, *nextRetryAt)
			d.NextRetryAt = &t
		} else {
			d.NextRetryAt = nil
		}
		d.UpdatedAt = time.Now()
	}
	return nil
}

func (m *MockStore) GetDeliveryWithAttempts(_ context.Context, deliveryID string) (*model.DeliveryWithAttempts, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	d, ok := m.deliveries[deliveryID]
	if !ok {
		return nil, ErrNotFound
	}
	attempts := m.deliveryAttempts[deliveryID]
	if attempts == nil {
		attempts = []model.DeliveryAttempt{}
	}
	return &model.DeliveryWithAttempts{Delivery: *d, Attempts: attempts}, nil
}

func (m *MockStore) ListDeliveriesByWebhook(_ context.Context, webhookID string) ([]model.Delivery, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var result []model.Delivery
	for _, d := range m.deliveries {
		if d.WebhookID == webhookID {
			result = append(result, *d)
		}
	}
	return result, nil
}

func (m *MockStore) FetchRetryableDeliveries(_ context.Context, limit int) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var ids []string
	now := time.Now()
	for _, d := range m.deliveries {
		if len(ids) >= limit {
			break
		}
		if d.Status == model.StatusFailed && d.NextRetryAt != nil && d.NextRetryAt.Before(now) && d.AttemptCount < d.MaxRetries {
			ids = append(ids, d.ID)
		}
	}
	return ids, nil
}

func (m *MockStore) RecordAttempt(_ context.Context, attempt model.DeliveryAttempt) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	attempt.ID = uuid.New().String()
	attempt.CreatedAt = time.Now()
	m.deliveryAttempts[attempt.DeliveryID] = append(m.deliveryAttempts[attempt.DeliveryID], attempt)
	return nil
}

// GetDelivery is a test helper that returns a delivery by ID.
func (m *MockStore) GetDelivery(id string) *model.Delivery {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.deliveries[id]
}
