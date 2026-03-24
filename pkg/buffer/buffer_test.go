package buffer_test

import (
	"github.com/oguzkzlts/go-stream-processor/internal/config"
	"github.com/oguzkzlts/go-stream-processor/internal/model"
	"github.com/oguzkzlts/go-stream-processor/pkg/buffer"
	"testing"
	"time"
)

func TestEventBuffer_OrderingLogic(t *testing.T) {
	outChan := make(chan []model.EnrichedEvent, 1)
	getTime := func(e model.EnrichedEvent) int64 { return e.GameTS }
	getArrival := func(e model.EnrichedEvent) time.Time { return e.ServerTime }
	// Use a long interval to prevent auto-flush
	eb := buffer.NewEventBuffer[model.EnrichedEvent](outChan, getTime, getArrival, 1*time.Hour, config.DelayAllowed)

	// Add events out of order to stress-test sorting
	eb.Add(model.EnrichedEvent{MatchID: "m-1", GameTS: 300})
	eb.Add(model.EnrichedEvent{MatchID: "m-1", GameTS: 100})
	eb.Add(model.EnrichedEvent{MatchID: "m-1", GameTS: 200})

	eb.Close() // Force flush
	events := <-outChan

	if len(events) != 3 {
		t.Fatalf("Expected 3 events, got %d", len(events))
	}
	if events[0].GameTS != 100 || events[2].GameTS != 300 {
		t.Errorf("Sorting failed. Got: %v", events)
	}
}

func TestEventBuffer_CloseIsIdempotent(t *testing.T) {
	outChan := make(chan []model.EnrichedEvent, 1)
	getTime := func(e model.EnrichedEvent) int64 { return e.GameTS }
	getArrival := func(e model.EnrichedEvent) time.Time { return e.ServerTime }

	eb := buffer.NewEventBuffer[model.EnrichedEvent](outChan, getTime, getArrival, 1*time.Hour, config.DelayAllowed)
	eb.Add(model.EnrichedEvent{MatchID: "m-1", GameTS: 1})

	eb.Close()
	eb.Close()

	events := <-outChan
	if len(events) != 1 {
		t.Fatalf("expected final flush to keep one event, got %d", len(events))
	}
}
