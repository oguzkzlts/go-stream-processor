package telemetry

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// EventsIngestedTotal tracks successfully parsed events
	EventsIngestedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "xtreamstream_events_ingested_total",
		Help: "The total number of events successfully ingested",
	})

	// EventsDroppedTotal tracks events we threw away, labeled by the reason
	EventsDroppedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "xtreamstream_events_dropped_total",
		Help: "The total number of dropped events",
	}, []string{"reason"}) // Labels allow SREs to filter by "malformed", "missing_match", etc.

	// StorageRetriesTotal tracks how many times we had to retry a storage write
	StorageRetriesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "xtreamstream_storage_retries_total",
		Help: "Total number of storage write retries",
	})

	// StorageFailuresTotal tracks batches that failed even after retries
	StorageFailuresTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "xtreamstream_storage_failures_total",
		Help: "Total number of batches dropped after max storage retries",
	})

	// EventsLateTotal tracks events that arrive after the Watermark has passed
	EventsLateTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "xtreamstream_events_late_total",
		Help: "The total number of events arriving after the watermark threshold",
	})
)
