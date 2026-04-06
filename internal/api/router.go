package api

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/webhookservice/internal/store"
)

func NewRouter(h *Handlers, s store.Store) http.Handler {
	r := chi.NewRouter()

	r.Use(RequestID)
	r.Use(Logger)
	r.Use(Recoverer)

	r.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		if err := s.Ping(r.Context()); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unhealthy", "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "healthy"})
	})

	r.Handle("/metrics", promhttp.Handler())

	r.Route("/api/v1", func(r chi.Router) {
		r.Post("/webhooks", h.HandleCreateWebhook)
		r.Get("/webhooks", h.HandleListWebhooks)
		r.Get("/webhooks/{id}", h.HandleGetWebhook)
		r.Delete("/webhooks/{id}", h.HandleDeactivateWebhook)
		r.Get("/webhooks/{id}/deliveries", h.HandleListWebhookDeliveries)

		r.Post("/events", h.HandleIngestEvent)

		r.Get("/deliveries/{id}", h.HandleGetDelivery)
	})

	return r
}
