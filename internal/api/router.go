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

	writeLimiter := NewRateLimiter(100, 200)  // 100 req/s per IP, burst 200
	readLimiter := NewRateLimiter(500, 1000)  // 500 req/s per IP, burst 1000

	r.Route("/api/v1", func(r chi.Router) {
		r.With(writeLimiter.Middleware).Post("/webhooks", h.HandleCreateWebhook)
		r.With(readLimiter.Middleware).Get("/webhooks", h.HandleListWebhooks)
		r.With(readLimiter.Middleware).Get("/webhooks/{id}", h.HandleGetWebhook)
		r.With(writeLimiter.Middleware).Delete("/webhooks/{id}", h.HandleDeactivateWebhook)
		r.With(readLimiter.Middleware).Get("/webhooks/{id}/deliveries", h.HandleListWebhookDeliveries)

		r.With(writeLimiter.Middleware).Post("/events", h.HandleIngestEvent)

		r.With(readLimiter.Middleware).Get("/deliveries/{id}", h.HandleGetDelivery)
	})

	return r
}
