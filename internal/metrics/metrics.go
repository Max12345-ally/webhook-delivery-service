package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	EventsIngested = promauto.NewCounter(prometheus.CounterOpts{
		Name: "webhooks_events_ingested_total",
		Help: "Total number of events ingested.",
	})

	DeliveriesCreated = promauto.NewCounter(prometheus.CounterOpts{
		Name: "webhooks_deliveries_created_total",
		Help: "Total number of delivery records created during fan-out.",
	})

	DeliveriesAttempted = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "webhooks_deliveries_attempted_total",
		Help: "Total delivery attempts by outcome.",
	}, []string{"status"})

	DeliveryLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "webhooks_delivery_latency_seconds",
		Help:    "HTTP delivery round-trip latency in seconds.",
		Buckets: prometheus.ExponentialBuckets(0.01, 2, 12),
	})

	WorkerPoolSize = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "webhooks_worker_pool_size",
		Help: "Current number of delivery workers.",
	})

	RetryQueueDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "webhooks_retry_queue_depth",
		Help: "Number of deliveries waiting for retry.",
	})

	ChannelDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "webhooks_channel_depth",
		Help: "Current number of items in the delivery channel.",
	})
)
