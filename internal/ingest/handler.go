package ingest

import (
	"github.com/oguzkzlts/go-stream-processor/internal/config"
	"github.com/oguzkzlts/go-stream-processor/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"io"
	"net/http"
	"time"

	"github.com/oguzkzlts/go-stream-processor/internal/model"
)

const MaxBodySize = config.MaxIngestBodySize // 1 MB

// Handler manages the HTTP ingestion of event batches.
type Handler struct {
	ingestChan chan<- model.RawBatch
	tracer     trace.Tracer
}

// NewHandler creates a new ingest handler with the required dependencies.
func NewHandler(ch chan<- model.RawBatch, tr trace.Tracer) *Handler {
	return &Handler{
		ingestChan: ch,
		tracer:     tr,
	}
}

// ServeHTTP implements the http.Handler interface.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	tracer := h.tracer
	if tracer == nil {
		tracer = telemetry.Tracer
	}
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("xtreamstream-ingest")
	}

	// Start the root span for the request
	ctx, span := tracer.Start(r.Context(), "Ingest_HTTP_Request")
	defer span.End()

	// Only accept POST requests
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if r.Header.Get("Content-Encoding") != "gzip" {
		http.Error(w, "Content-Encoding must be gzip", http.StatusUnsupportedMediaType)
		return
	}

	// Instantly capture the server-side arrival time
	arrivalTime := time.Now()

	// Close the body that was provided by the request
	defer r.Body.Close()

	// Enforce the 1 MB payload limit
	r.Body = http.MaxBytesReader(w, r.Body, MaxBodySize)
	payload, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "Payload too large or bad request", http.StatusBadRequest)
		return
	}

	// Package the raw data
	batch := model.RawBatch{
		Payload:     payload,
		ArrivalTime: arrivalTime,
		Ctx:         ctx, // Pass the trace context
	}

	// Fast-Accept Fan-in: Push to the channel
	select {
	case h.ingestChan <- batch:
		w.WriteHeader(http.StatusAccepted)
	default:
		// Making the failure searchable/indexable
		span.SetAttributes(
			attribute.String("outcome", "dropped"),
			attribute.String("drop.reason", "ingest_channel_full"),
		)
		// Marking the exact point in time the drop occurred
		span.AddEvent("dropped_due_to_backpressure")

		telemetry.EventsDroppedTotal.WithLabelValues("pipeline_full").Inc()

		http.Error(w, "Service Unavailable - Pipeline full", http.StatusServiceUnavailable)
	}
}
