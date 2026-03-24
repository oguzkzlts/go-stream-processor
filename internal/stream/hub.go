package stream

import (
	"github.com/oguzkzlts/go-stream-processor/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"log/slog"
	"sync"

	"github.com/oguzkzlts/go-stream-processor/internal/model"
)

// Hub manages gRPC client subscriptions and fans out events to them safely.
type Hub struct {
	mu sync.RWMutex
	// Maps a matchID to a set of subscriber channels
	subs map[string]map[chan []model.EnrichedEvent]struct{}
}

// NewHub creates a new delivery hub.
func NewHub() *Hub {
	return &Hub{
		subs: make(map[string]map[chan []model.EnrichedEvent]struct{}),
	}
}

// Subscribe registers a new client channel for a specific match.
func (h *Hub) Subscribe(matchID string, ch chan []model.EnrichedEvent) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if _, exists := h.subs[matchID]; !exists {
		h.subs[matchID] = make(map[chan []model.EnrichedEvent]struct{})
	}

	// Use an empty struct as the map value
	h.subs[matchID][ch] = struct{}{}
	slog.Info("Client subscribed to match", "match_id", matchID)
}

// Unsubscribe removes a client channel for a specific match.
func (h *Hub) Unsubscribe(matchID string, ch chan []model.EnrichedEvent) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if subscribers, exists := h.subs[matchID]; exists {
		delete(subscribers, ch)
		// Clean up the match map if no one is listening anymore to prevent memory leaks
		if len(subscribers) == 0 {
			delete(h.subs, matchID)
		}
	}
	slog.Info("Client unsubscribed from match", "match_id", matchID)
}

// Broadcast implements the pipeline.StreamHubSink interface.
// It routes the batch to all clients currently subscribed to the matchID.
func (h *Hub) Broadcast(matchID string, batch []model.EnrichedEvent) {
	h.mu.RLock()
	subscribers, exists := h.subs[matchID]

	// If nobody is listening to this match, we can just return early.
	if !exists || len(subscribers) == 0 {
		h.mu.RUnlock()
		return
	}

	// Copy the target channels into a slice so we can release the mutex quickly.
	targets := make([]chan []model.EnrichedEvent, 0, len(subscribers))
	for ch := range subscribers {
		targets = append(targets, ch)
	}
	h.mu.RUnlock()

	// Fan-out the batch to every subscribed client
	for _, ch := range targets {
		select {
		case ch <- batch:
			// Success
		default:
			// BACK-PRESSURE: The client is too slow Trace the drop event specifically
			// Check if Tracer exists before use to prevent panics in tests
			if telemetry.Tracer != nil && len(batch) > 0 {
				_, span := telemetry.Tracer.Start(batch[0].Ctx, "Drop_Slow_Subscriber")
				span.SetAttributes(attribute.String("reason", "backpressure"))
				span.End()
			}
			telemetry.EventsDroppedTotal.WithLabelValues("slow_subscriber").Inc()
			slog.Warn("Dropped batch for slow subscriber", "match_id", matchID)
		}
	}
}
