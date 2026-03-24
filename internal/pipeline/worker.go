package pipeline

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	pb "github.com/oguzkzlts/go-stream-processor/api/proto"
	"github.com/oguzkzlts/go-stream-processor/internal/model"
	"github.com/oguzkzlts/go-stream-processor/internal/telemetry"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"log/slog"
	"sync"
)

// EventRouter is an interface that allows the worker to send processed events
// to the correct match-specific generic buffer.
type EventRouter interface {
	Route(matchID string, event model.EnrichedEvent)
}

// routingFields is a minimal struct used to quickly extract only the fields needed
// for routing and ordering, ignoring the rest of the arbitrary JSON.
type routingFields struct {
	MatchID   string `json:"match_id"`
	Timestamp int64  `json:"timestamp"`
}

// StartWorkers boots up a fixed pool of goroutines to process incoming batches concurrently.
func StartWorkers(ctx context.Context, numWorkers int, ingestChan <-chan model.RawBatch, router EventRouter) <-chan struct{} {
	workersDone := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for {
				select {
				case batch, ok := <-ingestChan:
					if !ok {
						return // Channel closed, worker finishes its task and exits
					}
					processBatch(batch, router)
				case <-ctx.Done():
					return // Context cancelled, exit immediately
				}
			}
		}(i)
	}

	// Background goroutine to close the signal channel when WG hits zero
	go func() {
		wg.Wait()
		close(workersDone)
	}()

	return workersDone
}

func processBatch(batch model.RawBatch, router EventRouter) {
	ctx := batch.Ctx
	if ctx == nil {
		ctx = context.Background()
	}

	tracer := telemetry.Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("xtreamstream-worker")
	}

	ctx, span := tracer.Start(ctx, "ProcessBatch")
	defer span.End()

	// Decompress the GZIP payload
	gzipReader, err := gzip.NewReader(bytes.NewReader(batch.Payload))
	if err != nil {
		telemetry.EventsDroppedTotal.WithLabelValues("gzip_decompress_error").Inc()
		return
	}
	defer gzipReader.Close()

	// Using a streaming decoder to reduce memory allocations
	decoder := json.NewDecoder(gzipReader)

	// Expecting a JSON array start '['
	if _, err := decoder.Token(); err != nil {
		slog.Error("Invalid JSON: expected array start", "error", err)
		return
	}

	for decoder.More() {
		var rawJSON json.RawMessage
		if err := decoder.Decode(&rawJSON); err != nil {
			telemetry.EventsDroppedTotal.WithLabelValues("malformed_json").Inc()
			continue
		}

		// Lightweight peek for routing fields
		var fields routingFields
		if err := json.Unmarshal(rawJSON, &fields); err != nil || fields.MatchID == "" {
			telemetry.EventsDroppedTotal.WithLabelValues("invalid_fields").Inc()
			continue
		}

		// Compact into binary ONCE at the boundary
		pbEvent := &pb.Event{
			MatchId:           fields.MatchID,
			GameTimestamp:     fields.Timestamp,
			ServerArrivalTime: batch.ArrivalTime.UnixNano(),
			Payload:           rawJSON,
		}

		binData, err := proto.Marshal(pbEvent)
		if err != nil {
			telemetry.EventsDroppedTotal.WithLabelValues("protobuf_marshal_error").Inc()
			continue
		}

		enriched := model.EnrichedEvent{
			MatchID:    fields.MatchID,
			GameTS:     fields.Timestamp,
			ServerTime: batch.ArrivalTime,
			BinaryData: binData,
			Ctx:        context.WithoutCancel(ctx), // Trace persistence
		}

		telemetry.EventsIngestedTotal.Inc()
		router.Route(fields.MatchID, enriched)
	}
}
