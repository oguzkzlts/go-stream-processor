package pipeline

import (
	"context"
	"github.com/oguzkzlts/go-stream-processor/internal/config"
	"github.com/oguzkzlts/go-stream-processor/internal/telemetry"
	"log/slog"
	"sync"
	"time"

	"github.com/oguzkzlts/go-stream-processor/internal/model"
	"github.com/oguzkzlts/go-stream-processor/pkg/buffer"
	"go.opentelemetry.io/otel/trace"
)

// StorageSink defines the contract for the mock object store.
type StorageSink interface {
	SaveBatch(batch []model.EnrichedEvent) error
}

// StreamHubSink defines the contract for the gRPC Delivery manager.
type StreamHubSink interface {
	Broadcast(matchID string, batch []model.EnrichedEvent)
}

// Dispatcher manages generic buffers per match and fans out the sorted batches.
type Dispatcher struct {
	mu            sync.RWMutex
	buffers       map[string]*buffer.EventBuffer[model.EnrichedEvent]
	lastActive    map[string]time.Time       // Track last activity per match
	outChan       chan []model.EnrichedEvent // Unified channel for all buffers to flush into
	storage       StorageSink
	streamHub     StreamHubSink
	flushInterval time.Duration
}

// NewDispatcher initializes the central routing component.
func NewDispatcher(storage StorageSink, streamHub StreamHubSink, flushIntv time.Duration) *Dispatcher {
	return &Dispatcher{
		buffers:       make(map[string]*buffer.EventBuffer[model.EnrichedEvent]),
		lastActive:    make(map[string]time.Time), // Initialize activity tracker
		outChan:       make(chan []model.EnrichedEvent, config.OutChanSize),
		storage:       storage,
		streamHub:     streamHub,
		flushInterval: flushIntv,
	}
}

// Start runs a background goroutine to listen for flushed batches and fan them out.
func (d *Dispatcher) Start(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)

		// Janitor: Ticker to periodically clean up idle buffers
		cleanupTicker := time.NewTicker(config.CleanupInterval)
		defer cleanupTicker.Stop()

		// Helper function to drain the channel during a graceful shutdown
		drainAndExit := func() {
			d.CloseAll()
			// Give it a reasonable window
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			totalDropped := 0
			for {
				select {
				case flushedBatch, ok := <-d.outChan:
					if !ok {
						slog.Info("Shutdown: All batches drained successfully")
						return
					}
					if err := d.storage.SaveBatch(flushedBatch); err != nil {
						totalDropped += len(flushedBatch)
					}
				case <-shutdownCtx.Done():
					slog.Error("Shutdown: Timeout reached. Data was lost.",
						"approx_lost_events", totalDropped+len(d.outChan))
					return
				}
			}
		}

		for {
			select {
			case <-ctx.Done():
				// Graceful shutdown triggered from main.go
				drainAndExit()
				return

			case <-cleanupTicker.C:
				// Evict match buffers that haven't seen activity for TTL
				d.cleanupIdleBuffers(config.MatchTTL)

			case batch := <-d.outChan:
				if len(batch) > 0 {
					// Update last active time for this match during a successful flush
					d.mu.Lock()
					d.lastActive[batch[0].MatchID] = time.Now()
					d.mu.Unlock()

					tracer := telemetry.Tracer
					if tracer == nil {
						tracer = trace.NewNoopTracerProvider().Tracer("xtreamstream-dispatcher")
					}

					// Use context.WithoutCancel to ensure the trace completes during shutdown
					parentCtx := batch[0].Ctx
					if parentCtx == nil {
						parentCtx = context.Background()
					}

					// Continue tracing using the context attached to the first event in the batch
					undeadCtx := context.WithoutCancel(batch[0].Ctx)
					spanCtx, span := tracer.Start(undeadCtx, "Dispatcher_ProcessBatch")

					// Strict Gating with Retry and Exponential Backoff
					backoff := config.InitialBackoff
					var err error

					for attempt := 0; attempt <= config.MaxStorageRetries; attempt++ {
						// Trace the individual storage attempt
						_, storageSpan := tracer.Start(spanCtx, "Storage_SaveBatch")
						err = d.storage.SaveBatch(batch)
						storageSpan.End()

						if err == nil {
							break // Success! Exit the retry loop.
						}

						telemetry.StorageRetriesTotal.Inc()

						// If we haven't hit the max retries yet, wait and try again
						if attempt < config.MaxStorageRetries {
							// Wait for the backoff duration, OR abort if the server shuts down
							select {
							case <-time.After(backoff):
								backoff *= 2 // Double the wait time for the next attempt
							case <-ctx.Done():
								// If shutdown triggered while sleeping, drain the remaining events
								span.End()
								drainAndExit()
								return
							}
						}
					}

					// If it still failed after all retries, we must drop it
					if err != nil {
						telemetry.StorageFailuresTotal.Inc()
						span.RecordError(err)
						slog.Error("CRITICAL: Dropping batch after failed storage retries",
							"match_id", batch[0].MatchID,
							"error", err,
						)
						span.End()
						continue
					}
					// Only Fan-out to Delivery if storage succeeded
					d.streamHub.Broadcast(batch[0].MatchID, batch)
					span.End()
				}
			}
		}
	}()
	return done
}

// cleanupIdleBuffers iterates through matches and closes those past the TTL
func (d *Dispatcher) cleanupIdleBuffers(ttl time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	for matchID, lastSeen := range d.lastActive {
		if now.Sub(lastSeen) > ttl {
			// Stop the buffer ticker and remove from memory
			if buf, ok := d.buffers[matchID]; ok {
				buf.Close()
			}
			delete(d.buffers, matchID)
			delete(d.lastActive, matchID)
			slog.Info("Memory Cleanup: Evicted idle match buffer", "match_id", matchID)
		}
	}
}

// Route fulfills the EventRouter interface and finds or creates the specific buffer for a matchID.
func (d *Dispatcher) Route(matchID string, event model.EnrichedEvent) {
	d.mu.Lock()
	buf, exists := d.buffers[matchID]
	if !exists {
		getTime := func(e model.EnrichedEvent) int64 { return e.GameTS }
		getArrival := func(e model.EnrichedEvent) time.Time { return e.ServerTime }
		buf = buffer.NewEventBuffer(
			d.outChan,
			getTime,
			getArrival,
			config.DelayAllowed,
			d.flushInterval,
		)
		d.buffers[matchID] = buf
	}
	d.lastActive[matchID] = time.Now()
	d.mu.Unlock()
	buf.Add(event)
}

// CloseAll safely shuts down all active match buffers.
func (d *Dispatcher) CloseAll() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, buf := range d.buffers {
		buf.Close()
	}
}
