package outbox

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

// metrics holds the collectors of this package. They are registered once per
// process so that several Publishers can live in one test binary.
type metrics struct {
	unpublished    prometheus.Gauge
	claimed        prometheus.Gauge
	publishBatch   prometheus.Histogram
	publishLatency prometheus.Histogram
	publishErrors  *prometheus.CounterVec
	deadLettered   prometheus.Counter
	wakes          *prometheus.CounterVec
	pruneDeleted   prometheus.Counter
}

var (
	metricsOnce sync.Once
	shared      metrics
)

func registerMetrics() metrics {
	metricsOnce.Do(func() {
		shared = metrics{
			unpublished: prometheus.NewGauge(prometheus.GaugeOpts{
				Name: "outbox_unpublished_events",
				Help: "Rows in outbox_events that are neither published nor dead-lettered.",
			}),
			claimed: prometheus.NewGauge(prometheus.GaugeOpts{
				Name: "outbox_claimed_events",
				Help: "Unpublished rows with a live publisher lease.",
			}),
			publishBatch: prometheus.NewHistogram(prometheus.HistogramOpts{
				Name:    "outbox_publish_batch_size",
				Help:    "Number of events sent in one PublishBatch call.",
				Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000},
			}),
			publishLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
				Name:    "outbox_publish_duration_seconds",
				Help:    "Duration of one PublishBatch call.",
				Buckets: prometheus.DefBuckets,
			}),
			publishErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
				Name: "outbox_publish_errors_total",
				Help: "Infrastructure publish failures by reason.",
			}, []string{"reason"}),
			deadLettered: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "outbox_dead_lettered_total",
				Help: "Events that reached MaxPublishAttempts and were dead-lettered.",
			}),
			wakes: prometheus.NewCounterVec(prometheus.CounterOpts{
				Name: "outbox_wakes_total",
				Help: "Calls to Wake by outcome.",
			}, []string{"outcome"}),
			pruneDeleted: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "outbox_prune_deleted_total",
				Help: "Published rows removed by the prune job.",
			}),
		}
		// Register panics on duplicates, but metricsOnce makes that impossible
		// within the process. A caller that replaces the default registerer
		// after the first registration keeps the first collectors.
		prometheus.MustRegister(
			shared.unpublished,
			shared.claimed,
			shared.publishBatch,
			shared.publishLatency,
			shared.publishErrors,
			shared.deadLettered,
			shared.wakes,
			shared.pruneDeleted,
		)
	})
	return shared
}
