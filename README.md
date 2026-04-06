# Webhook Delivery Service

A high-throughput, reliable webhook delivery service built in Go. Designed to handle hundreds of thousands of webhook deliveries per minute with exactly-once delivery guarantees, HMAC-SHA256 payload signing, and automatic retries with exponential backoff.

## Architecture

```
                    ┌──────────────────────────────┐
                    │         HTTP API Layer        │
                    │  POST /events  POST /webhooks │
                    └──────────────┬───────────────┘
                                   │
                    ┌──────────────▼───────────────┐
                    │        Event Fan-Out          │
                    │  Creates delivery per webhook │
                    └──────────────┬───────────────┘
                                   │
                    ┌──────────────▼───────────────┐
                    │     Buffered Go Channel       │
                    │     (backpressure point)      │
                    └──────────────┬───────────────┘
                                   │
              ┌────────────────────┼────────────────────┐
              │                    │                    │
     ┌────────▼──────┐   ┌────────▼──────┐   ┌────────▼──────┐
     │   Worker 1    │   │   Worker 2    │   │   Worker N    │
     │  Claim + HTTP │   │  Claim + HTTP │   │  Claim + HTTP │
     └───────────────┘   └───────────────┘   └───────────────┘
              │                    │                    │
              └────────────────────┼────────────────────┘
                                   │
                    ┌──────────────▼───────────────┐
                    │      PostgreSQL (durable)     │
                    │  webhooks | events | deliver  │
                    └──────────────────────────────┘
                                   ▲
                    ┌──────────────┴───────────────┐
                    │      Retry Scheduler          │
                    │  Polls failed deliveries with │
                    │  FOR UPDATE SKIP LOCKED       │
                    └──────────────────────────────┘
```

### Core Components

| Component | Description |
|-----------|-------------|
| **API Layer** | chi-based HTTP server with webhook registration, event ingestion, and delivery status endpoints |
| **Fan-Out** | On event ingestion, queries active webhooks matching the event type and creates one delivery record per webhook |
| **Worker Pool** | N goroutines (default 256) consuming from a buffered channel. Each worker claims a delivery atomically, makes the HTTP call, and updates the status |
| **Delivery Engine** | Handles HTTP delivery with HMAC-SHA256 signing, configurable timeout, and response classification |
| **Retry Scheduler** | Background goroutine that polls for failed deliveries ready for retry using `FOR UPDATE SKIP LOCKED` |
| **PostgreSQL** | Durable storage for all state: webhooks, events, deliveries, and delivery attempt history |

## Quick Start

### With Docker Compose (recommended)

```bash
docker-compose up --build
```

This starts PostgreSQL and the webhook service on port 8080.

### Without Docker

Prerequisites: Go 1.22+, PostgreSQL 14+

```bash
# Start PostgreSQL and create the database
psql -U postgres -c "CREATE DATABASE webhooks;"
psql -U postgres -d webhooks -f migrations/001_initial.sql

# Run the service
export DATABASE_URL="postgres://postgres:postgres@localhost:5432/webhooks?sslmode=disable"
make run
```

### Run Tests

```bash
make test
```

## API Reference

### Register a Webhook

```bash
curl -X POST http://localhost:8080/api/v1/webhooks \
  -H "Content-Type: application/json" \
  -d '{
    "url": "https://example.com/webhook",
    "secret": "my-secret-key",
    "event_types": ["push", "pull_request"]
  }'
```

Response (201 Created):
```json
{
  "id": "a1b2c3d4-...",
  "url": "https://example.com/webhook",
  "event_types": ["push", "pull_request"],
  "active": true,
  "created_at": "2026-04-06T12:00:00Z",
  "updated_at": "2026-04-06T12:00:00Z"
}
```

### Ingest an Event

```bash
curl -X POST http://localhost:8080/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "evt-unique-123",
    "event_type": "push",
    "payload": {
      "repository": "myorg/myrepo",
      "ref": "refs/heads/main",
      "commits": [{"id": "abc123", "message": "Fix bug"}]
    }
  }'
```

Response (202 Accepted):
```json
{
  "event": { "id": "...", "event_type": "push", ... },
  "deliveries": 2,
  "delivery_ids": ["del-1", "del-2"]
}
```

### Check Delivery Status

```bash
curl http://localhost:8080/api/v1/deliveries/{delivery_id}
```

### List Webhooks

```bash
curl http://localhost:8080/api/v1/webhooks
```

### Deactivate a Webhook

```bash
curl -X DELETE http://localhost:8080/api/v1/webhooks/{webhook_id}
```

### List Deliveries for a Webhook

```bash
curl http://localhost:8080/api/v1/webhooks/{webhook_id}/deliveries
```

### Health Check

```bash
curl http://localhost:8080/health
```

### Prometheus Metrics

```bash
curl http://localhost:8080/metrics
```

## Configuration

All configuration is via environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `DATABASE_URL` | `postgres://webhooks:webhooks@localhost:5432/webhooks?sslmode=disable` | PostgreSQL connection string |
| `SERVER_PORT` | `8080` | HTTP server port |
| `WORKER_COUNT` | `256` | Number of concurrent delivery workers |
| `DELIVERY_TIMEOUT` | `10s` | HTTP timeout for webhook delivery |
| `MAX_RETRIES` | `6` | Maximum delivery retry attempts |
| `RETRY_POLL_INTERVAL` | `5s` | How often to poll for retryable deliveries |
| `DB_MAX_CONNS` | `50` | Maximum PostgreSQL connections in the pool |
| `CHANNEL_BUFFER_SIZE` | `10000` | Buffered channel size for delivery queue |
| `LOG_LEVEL` | `info` | Log level (debug, info, warn, error) |

## Webhook Delivery Format

When delivering a webhook, the service sends a POST request with these headers:

| Header | Description |
|--------|-------------|
| `Content-Type` | `application/json` |
| `User-Agent` | `WebhookService/1.0` |
| `X-Webhook-ID` | Unique delivery ID |
| `X-Webhook-Event` | Event type (e.g., `push`) |
| `X-Webhook-Signature-256` | HMAC-SHA256 signature: `t=<timestamp>,v1=<hex-digest>` |

### Verifying Signatures

Receivers should verify the signature by computing HMAC-SHA256 of the request body with the shared secret and comparing it to the `v1=` portion of the header:

```python
import hmac, hashlib

def verify(secret, body, signature_header):
    parts = dict(p.split("=", 1) for p in signature_header.split(","))
    expected = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, parts["v1"])
```

## Retry Strategy

Failed deliveries are retried with exponential backoff + jitter:

| Attempt | Backoff |
|---------|---------|
| 1 | 10 seconds |
| 2 | 30 seconds |
| 3 | 1 minute |
| 4 | 5 minutes |
| 5 | 15 minutes |
| 6 | 1 hour |

Response classification:
- **2xx**: Success (delivery complete)
- **4xx** (except 429): Permanent failure (no retry)
- **429**: Rate limited (retry)
- **5xx / timeout / network error**: Transient failure (retry)

## Architectural Decisions

### How I Thought About Scale

The service is designed around a "shared nothing" worker pool model where the database is the single source of truth. This gives us several properties that matter at scale:

**1. Database as the coordination layer.** Instead of introducing a separate message queue (Kafka, RabbitMQ), I use PostgreSQL with `FOR UPDATE SKIP LOCKED` as a lightweight work queue. This eliminates an entire infrastructure dependency while still supporting safe concurrent processing across multiple service instances. At moderate scale (tens of thousands per second), this works well because modern PostgreSQL handles high write throughput efficiently, especially with partial indexes on the deliveries table.

**2. Backpressure through bounded channels.** The buffered Go channel between fan-out and workers acts as an in-process queue with a hard capacity limit. When the channel fills up, the event ingestion endpoint naturally slows down rather than accepting more work than the system can handle. This prevents cascading failures and OOM conditions.

**3. Idempotency at every layer.** Duplicate events are rejected by a UNIQUE constraint on `idempotency_key`. Duplicate fan-out is prevented by a UNIQUE constraint on `(event_id, webhook_id)`. Duplicate delivery is prevented by optimistic locking on the delivery status (`UPDATE ... WHERE status IN ('pending','failed')`). This means the system is safe to retry at any point without risk of double-delivery.

**4. Horizontal scalability.** Multiple instances of the service can run simultaneously. The `FOR UPDATE SKIP LOCKED` query ensures that each delivery is claimed by exactly one worker across all instances. No leader election or distributed locking is needed.

### What Happens at 100k Webhooks per Second

At 100k deliveries/second, the bottleneck shifts to PostgreSQL write throughput and network I/O. Here's what I would do:

1. **Partition the deliveries table** by `created_at` (range partitioning) so that writes go to the latest partition and the retry scheduler only scans recent partitions.

2. **Replace the DB polling loop with Kafka** for the hot path. Events get published to a Kafka topic, consumers handle fan-out and delivery, and PostgreSQL becomes the durable state store (write-behind). This separates the high-throughput event stream from the durable state.

3. **Shard by webhook ID** so that deliveries to the same endpoint are handled by the same worker. This enables per-endpoint rate limiting and connection reuse (HTTP keep-alive to the same host).

4. **Deploy a connection pooler** (PgBouncer) in front of PostgreSQL to handle thousands of concurrent connections from multiple service instances.

5. **Use batch inserts** for fan-out. Instead of one INSERT per delivery, batch all deliveries for a single event into one multi-row INSERT statement.

### How I Avoid Failures

- **Graceful shutdown**: On SIGTERM, the service stops accepting new requests, drains the worker pool (finishes in-flight deliveries), and then exits.
- **Connection pooling**: pgx pool reuses database connections, avoiding connection exhaustion.
- **Timeout isolation**: Each HTTP delivery has its own timeout context, preventing a slow endpoint from blocking the entire pool.
- **Structured logging + Prometheus metrics**: Every delivery attempt is logged with delivery ID, status code, and latency. Prometheus metrics expose throughput, latency histograms, and queue depth for alerting.
- **Append-only attempt log**: Every delivery attempt is recorded, making it possible to debug exactly what happened for any delivery.

## Database Schema

Four tables form the core data model:

- **webhooks** - Registered endpoints with URL, secret, and subscribed event types
- **events** - Ingested events with idempotency key (UNIQUE), event type, and JSON payload
- **deliveries** - Fan-out records linking events to webhooks with delivery status tracking
- **delivery_attempts** - Append-only log of every HTTP attempt with status code, response, and latency

See `migrations/001_initial.sql` for the full schema.

## Project Structure

```
cmd/server/main.go          Entry point with graceful shutdown
internal/
  config/config.go          Environment-based configuration
  api/
    router.go               chi HTTP router setup
    handlers.go             Request handlers (webhooks, events, deliveries)
    middleware.go            Request ID, logging, panic recovery
    handlers_test.go         API integration tests
  model/types.go            Domain types and DTOs
  store/
    store.go                Storage interface
    postgres.go             PostgreSQL implementation
    mock.go                 In-memory mock for testing
  delivery/
    engine.go               HTTP delivery with HMAC signing
    engine_test.go          Engine unit tests
    worker.go               Concurrent worker pool
    worker_test.go          Worker pool tests
    retry.go                Retry scheduler with backoff
    retry_test.go           Backoff calculation tests
  metrics/metrics.go        Prometheus metrics
migrations/001_initial.sql  PostgreSQL schema
docker-compose.yml          PostgreSQL + service
Dockerfile                  Multi-stage build
Makefile                    Build, test, run commands
```
