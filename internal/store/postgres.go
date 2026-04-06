package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/webhookservice/internal/model"
)

var ErrNotFound = errors.New("not found")

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool}
}

func (s *PostgresStore) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// --- Webhooks ---

func (s *PostgresStore) CreateWebhook(ctx context.Context, req model.CreateWebhookRequest) (*model.Webhook, error) {
	w := &model.Webhook{}
	err := s.pool.QueryRow(ctx,
		`INSERT INTO webhooks (url, secret, event_types)
		 VALUES ($1, $2, $3)
		 RETURNING id, url, secret, event_types, active, created_at, updated_at`,
		req.URL, req.Secret, req.EventTypes,
	).Scan(&w.ID, &w.URL, &w.Secret, &w.EventTypes, &w.Active, &w.CreatedAt, &w.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("create webhook: %w", err)
	}
	return w, nil
}

func (s *PostgresStore) GetWebhook(ctx context.Context, id string) (*model.Webhook, error) {
	w := &model.Webhook{}
	err := s.pool.QueryRow(ctx,
		`SELECT id, url, secret, event_types, active, created_at, updated_at
		 FROM webhooks WHERE id = $1`, id,
	).Scan(&w.ID, &w.URL, &w.Secret, &w.EventTypes, &w.Active, &w.CreatedAt, &w.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get webhook: %w", err)
	}
	return w, nil
}

func (s *PostgresStore) ListWebhooks(ctx context.Context) ([]model.Webhook, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, url, secret, event_types, active, created_at, updated_at
		 FROM webhooks ORDER BY created_at DESC`)
	if err != nil {
		return nil, fmt.Errorf("list webhooks: %w", err)
	}
	defer rows.Close()

	var webhooks []model.Webhook
	for rows.Next() {
		var w model.Webhook
		if err := rows.Scan(&w.ID, &w.URL, &w.Secret, &w.EventTypes, &w.Active, &w.CreatedAt, &w.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan webhook: %w", err)
		}
		webhooks = append(webhooks, w)
	}
	return webhooks, rows.Err()
}

func (s *PostgresStore) DeactivateWebhook(ctx context.Context, id string) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE webhooks SET active = false, updated_at = now() WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("deactivate webhook: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *PostgresStore) GetActiveWebhooksForEventType(ctx context.Context, eventType string) ([]model.Webhook, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, url, secret, event_types, active, created_at, updated_at
		 FROM webhooks
		 WHERE active = true AND (event_types = '{}' OR $1 = ANY(event_types))`, eventType)
	if err != nil {
		return nil, fmt.Errorf("get active webhooks: %w", err)
	}
	defer rows.Close()

	var webhooks []model.Webhook
	for rows.Next() {
		var w model.Webhook
		if err := rows.Scan(&w.ID, &w.URL, &w.Secret, &w.EventTypes, &w.Active, &w.CreatedAt, &w.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan webhook: %w", err)
		}
		webhooks = append(webhooks, w)
	}
	return webhooks, rows.Err()
}

// --- Events ---

// CreateEvent inserts an event. Returns (event, alreadyExisted, error).
// If the idempotency_key already exists, returns the existing event with alreadyExisted=true.
func (s *PostgresStore) CreateEvent(ctx context.Context, req model.IngestEventRequest) (*model.Event, bool, error) {
	payloadBytes, err := json.Marshal(req.Payload)
	if err != nil {
		return nil, false, fmt.Errorf("marshal payload: %w", err)
	}

	e := &model.Event{}
	err = s.pool.QueryRow(ctx,
		`INSERT INTO events (idempotency_key, event_type, payload)
		 VALUES ($1, $2, $3)
		 ON CONFLICT (idempotency_key) DO NOTHING
		 RETURNING id, idempotency_key, event_type, payload, created_at`,
		req.IdempotencyKey, req.EventType, payloadBytes,
	).Scan(&e.ID, &e.IdempotencyKey, &e.EventType, &e.Payload, &e.CreatedAt)

	if errors.Is(err, pgx.ErrNoRows) {
		// Already exists -- fetch it
		err = s.pool.QueryRow(ctx,
			`SELECT id, idempotency_key, event_type, payload, created_at
			 FROM events WHERE idempotency_key = $1`, req.IdempotencyKey,
		).Scan(&e.ID, &e.IdempotencyKey, &e.EventType, &e.Payload, &e.CreatedAt)
		if err != nil {
			return nil, false, fmt.Errorf("fetch existing event: %w", err)
		}
		return e, true, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("create event: %w", err)
	}
	return e, false, nil
}

// --- Deliveries ---

func (s *PostgresStore) CreateDelivery(ctx context.Context, eventID, webhookID string, maxRetries int) (*model.Delivery, error) {
	d := &model.Delivery{}
	err := s.pool.QueryRow(ctx,
		`INSERT INTO deliveries (event_id, webhook_id, max_retries)
		 VALUES ($1, $2, $3)
		 ON CONFLICT (event_id, webhook_id) DO NOTHING
		 RETURNING id, event_id, webhook_id, status, attempt_count, max_retries, next_retry_at, created_at, updated_at`,
		eventID, webhookID, maxRetries,
	).Scan(&d.ID, &d.EventID, &d.WebhookID, &d.Status, &d.AttemptCount, &d.MaxRetries, &d.NextRetryAt, &d.CreatedAt, &d.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil // duplicate, already exists
	}
	if err != nil {
		return nil, fmt.Errorf("create delivery: %w", err)
	}
	return d, nil
}

// ClaimDelivery atomically transitions a pending/failed delivery to delivering.
// Returns the delivery, webhook, and event needed for the HTTP call.
func (s *PostgresStore) ClaimDelivery(ctx context.Context, deliveryID string) (*model.Delivery, *model.Webhook, *model.Event, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	d := &model.Delivery{}
	err = tx.QueryRow(ctx,
		`UPDATE deliveries
		 SET status = 'delivering', attempt_count = attempt_count + 1, updated_at = now()
		 WHERE id = $1 AND status IN ('pending', 'failed')
		 RETURNING id, event_id, webhook_id, status, attempt_count, max_retries, next_retry_at, created_at, updated_at`,
		deliveryID,
	).Scan(&d.ID, &d.EventID, &d.WebhookID, &d.Status, &d.AttemptCount, &d.MaxRetries, &d.NextRetryAt, &d.CreatedAt, &d.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, nil, ErrNotFound
	}
	if err != nil {
		return nil, nil, nil, fmt.Errorf("claim delivery: %w", err)
	}

	w := &model.Webhook{}
	err = tx.QueryRow(ctx,
		`SELECT id, url, secret, event_types, active, created_at, updated_at
		 FROM webhooks WHERE id = $1`, d.WebhookID,
	).Scan(&w.ID, &w.URL, &w.Secret, &w.EventTypes, &w.Active, &w.CreatedAt, &w.UpdatedAt)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("get webhook for delivery: %w", err)
	}

	e := &model.Event{}
	err = tx.QueryRow(ctx,
		`SELECT id, idempotency_key, event_type, payload, created_at
		 FROM events WHERE id = $1`, d.EventID,
	).Scan(&e.ID, &e.IdempotencyKey, &e.EventType, &e.Payload, &e.CreatedAt)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("get event for delivery: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, nil, fmt.Errorf("commit claim: %w", err)
	}
	return d, w, e, nil
}

func (s *PostgresStore) MarkDeliverySucceeded(ctx context.Context, deliveryID string) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE deliveries SET status = 'succeeded', next_retry_at = NULL, updated_at = now()
		 WHERE id = $1`, deliveryID)
	if err != nil {
		return fmt.Errorf("mark succeeded: %w", err)
	}
	return nil
}

func (s *PostgresStore) MarkDeliveryFailed(ctx context.Context, deliveryID string, nextRetryAt *string) error {
	if nextRetryAt != nil {
		_, err := s.pool.Exec(ctx,
			`UPDATE deliveries SET status = 'failed', next_retry_at = $2, updated_at = now()
			 WHERE id = $1`, deliveryID, *nextRetryAt)
		return err
	}
	_, err := s.pool.Exec(ctx,
		`UPDATE deliveries SET status = 'failed', next_retry_at = NULL, updated_at = now()
		 WHERE id = $1`, deliveryID)
	return err
}

func (s *PostgresStore) GetDeliveryWithAttempts(ctx context.Context, deliveryID string) (*model.DeliveryWithAttempts, error) {
	d := &model.Delivery{}
	err := s.pool.QueryRow(ctx,
		`SELECT id, event_id, webhook_id, status, attempt_count, max_retries, next_retry_at, created_at, updated_at
		 FROM deliveries WHERE id = $1`, deliveryID,
	).Scan(&d.ID, &d.EventID, &d.WebhookID, &d.Status, &d.AttemptCount, &d.MaxRetries, &d.NextRetryAt, &d.CreatedAt, &d.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get delivery: %w", err)
	}

	rows, err := s.pool.Query(ctx,
		`SELECT id, delivery_id, attempt_num, status_code, response_body, error, latency_ms, created_at
		 FROM delivery_attempts WHERE delivery_id = $1 ORDER BY attempt_num ASC`, deliveryID)
	if err != nil {
		return nil, fmt.Errorf("get attempts: %w", err)
	}
	defer rows.Close()

	var attempts []model.DeliveryAttempt
	for rows.Next() {
		var a model.DeliveryAttempt
		if err := rows.Scan(&a.ID, &a.DeliveryID, &a.AttemptNum, &a.StatusCode, &a.ResponseBody, &a.Error, &a.LatencyMs, &a.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan attempt: %w", err)
		}
		attempts = append(attempts, a)
	}

	return &model.DeliveryWithAttempts{Delivery: *d, Attempts: attempts}, rows.Err()
}

func (s *PostgresStore) ListDeliveriesByWebhook(ctx context.Context, webhookID string) ([]model.Delivery, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, event_id, webhook_id, status, attempt_count, max_retries, next_retry_at, created_at, updated_at
		 FROM deliveries WHERE webhook_id = $1 ORDER BY created_at DESC LIMIT 100`, webhookID)
	if err != nil {
		return nil, fmt.Errorf("list deliveries: %w", err)
	}
	defer rows.Close()

	var deliveries []model.Delivery
	for rows.Next() {
		var d model.Delivery
		if err := rows.Scan(&d.ID, &d.EventID, &d.WebhookID, &d.Status, &d.AttemptCount, &d.MaxRetries, &d.NextRetryAt, &d.CreatedAt, &d.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan delivery: %w", err)
		}
		deliveries = append(deliveries, d)
	}
	return deliveries, rows.Err()
}

// FetchRetryableDeliveries finds deliveries ready for retry using FOR UPDATE SKIP LOCKED.
func (s *PostgresStore) FetchRetryableDeliveries(ctx context.Context, limit int) ([]string, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id FROM deliveries
		 WHERE status = 'failed'
		   AND next_retry_at IS NOT NULL
		   AND next_retry_at <= now()
		   AND attempt_count < max_retries
		 ORDER BY next_retry_at ASC
		 LIMIT $1
		 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return nil, fmt.Errorf("fetch retryable: %w", err)
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan retryable id: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *PostgresStore) RecordAttempt(ctx context.Context, attempt model.DeliveryAttempt) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO delivery_attempts (delivery_id, attempt_num, status_code, response_body, error, latency_ms)
		 VALUES ($1, $2, $3, $4, $5, $6)`,
		attempt.DeliveryID, attempt.AttemptNum, attempt.StatusCode, attempt.ResponseBody, attempt.Error, attempt.LatencyMs)
	if err != nil {
		return fmt.Errorf("record attempt: %w", err)
	}
	return nil
}
