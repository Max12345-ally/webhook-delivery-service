package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/webhookservice/internal/delivery"
	"github.com/webhookservice/internal/metrics"
	"github.com/webhookservice/internal/model"
	"github.com/webhookservice/internal/store"
)

type Handlers struct {
	store      store.Store
	workerPool *delivery.WorkerPool
	maxRetries int
}

func NewHandlers(s store.Store, wp *delivery.WorkerPool, maxRetries int) *Handlers {
	return &Handlers{store: s, workerPool: wp, maxRetries: maxRetries}
}

// --- Webhook Endpoints ---

func (h *Handlers) HandleCreateWebhook(w http.ResponseWriter, r *http.Request) {
	var req model.CreateWebhookRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if req.URL == "" {
		writeError(w, http.StatusBadRequest, "url is required")
		return
	}
	if len(req.Secret) < 16 {
		writeError(w, http.StatusBadRequest, "secret must be at least 16 characters")
		return
	}
	if err := validateWebhookURL(req.URL); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	webhook, err := h.store.CreateWebhook(r.Context(), req)
	if err != nil {
		slog.Error("create webhook failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to create webhook")
		return
	}

	writeJSON(w, http.StatusCreated, toWebhookResponse(webhook))
}

func (h *Handlers) HandleListWebhooks(w http.ResponseWriter, r *http.Request) {
	webhooks, err := h.store.ListWebhooks(r.Context())
	if err != nil {
		slog.Error("list webhooks failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to list webhooks")
		return
	}
	if webhooks == nil {
		webhooks = []model.Webhook{}
	}
	writeJSON(w, http.StatusOK, toWebhookListResponse(webhooks))
}

func (h *Handlers) HandleGetWebhook(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	webhook, err := h.store.GetWebhook(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "webhook not found")
		return
	}
	if err != nil {
		slog.Error("get webhook failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to get webhook")
		return
	}
	writeJSON(w, http.StatusOK, toWebhookResponse(webhook))
}

func (h *Handlers) HandleDeactivateWebhook(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	err := h.store.DeactivateWebhook(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "webhook not found")
		return
	}
	if err != nil {
		slog.Error("deactivate webhook failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to deactivate webhook")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// --- Event Ingestion ---

func (h *Handlers) HandleIngestEvent(w http.ResponseWriter, r *http.Request) {
	var req model.IngestEventRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if req.EventType == "" {
		writeError(w, http.StatusBadRequest, "event_type is required")
		return
	}
	if req.Payload == nil {
		writeError(w, http.StatusBadRequest, "payload is required")
		return
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = uuid.New().String()
	}

	event, alreadyExisted, err := h.store.CreateEvent(r.Context(), req)
	if err != nil {
		slog.Error("create event failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to create event")
		return
	}

	if alreadyExisted {
		writeJSON(w, http.StatusOK, IdempotentEventResponse{
			Event:   toEventResponse(event),
			Message: "event already exists (idempotent)",
		})
		return
	}

	metrics.EventsIngested.Inc()

	deliveryIDs, err := h.fanOut(r, event)
	if err != nil {
		slog.Error("fan-out failed", "error", err, "event_id", event.ID)
		writeError(w, http.StatusInternalServerError, "event created but fan-out failed")
		return
	}

	writeJSON(w, http.StatusAccepted, IngestEventResponse{
		Event:       toEventResponse(event),
		Deliveries:  len(deliveryIDs),
		DeliveryIDs: deliveryIDs,
	})
}

func (h *Handlers) fanOut(r *http.Request, event *model.Event) ([]string, error) {
	webhooks, err := h.store.GetActiveWebhooksForEventType(r.Context(), event.EventType)
	if err != nil {
		return nil, err
	}

	var deliveryIDs []string
	for _, wh := range webhooks {
		d, err := h.store.CreateDelivery(r.Context(), event.ID, wh.ID, h.maxRetries)
		if err != nil {
			slog.Error("create delivery failed", "event_id", event.ID, "webhook_id", wh.ID, "error", err)
			continue
		}
		if d == nil {
			continue // duplicate, already existed
		}
		metrics.DeliveriesCreated.Inc()
		deliveryIDs = append(deliveryIDs, d.ID)
		h.workerPool.Enqueue(d.ID)
	}

	return deliveryIDs, nil
}

// --- Delivery Status ---

func (h *Handlers) HandleGetDelivery(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	result, err := h.store.GetDeliveryWithAttempts(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "delivery not found")
		return
	}
	if err != nil {
		slog.Error("get delivery failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to get delivery")
		return
	}
	writeJSON(w, http.StatusOK, toDeliveryWithAttemptsResponse(result))
}

func (h *Handlers) HandleListWebhookDeliveries(w http.ResponseWriter, r *http.Request) {
	webhookID := chi.URLParam(r, "id")
	deliveries, err := h.store.ListDeliveriesByWebhook(r.Context(), webhookID)
	if err != nil {
		slog.Error("list deliveries failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to list deliveries")
		return
	}
	if deliveries == nil {
		deliveries = []model.Delivery{}
	}
	writeJSON(w, http.StatusOK, toDeliveryListResponse(deliveries))
}

// --- URL Validation ---

// blockedCIDRs is a pseudo-constant: populated once at init, never mutated after.
var blockedCIDRs []*net.IPNet

func init() {
	cidrs := []string{
		"127.0.0.0/8",
		"10.0.0.0/8",
		"172.16.0.0/12",
		"192.168.0.0/16",
		"169.254.0.0/16",
		"::1/128",
		"fc00::/7",
	}
	for _, cidr := range cidrs {
		_, block, _ := net.ParseCIDR(cidr)
		blockedCIDRs = append(blockedCIDRs, block)
	}
}

func isPrivateIP(ip net.IP) bool {
	for _, r := range blockedCIDRs {
		if r.Contains(ip) {
			return true
		}
	}
	return false
}

func validateWebhookURL(rawURL string) error {
	u, err := url.ParseRequestURI(rawURL)
	if err != nil {
		return fmt.Errorf("invalid url: %w", err)
	}

	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("url scheme must be http or https")
	}

	hostname := u.Hostname()
	if hostname == "" {
		return fmt.Errorf("url must contain a host")
	}

	if strings.EqualFold(hostname, "localhost") {
		return fmt.Errorf("url must not point to localhost")
	}

	if ip := net.ParseIP(hostname); ip != nil {
		if isPrivateIP(ip) {
			return fmt.Errorf("url must not point to a private or loopback address")
		}
	}

	return nil
}

// --- Helpers ---

func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
