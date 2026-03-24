package pipeline_test

import (
	"context"
	"testing"
	"time"

	"github.com/oguzkzlts/go-stream-processor/internal/model"
	"github.com/oguzkzlts/go-stream-processor/internal/pipeline"
	"github.com/oguzkzlts/go-stream-processor/internal/store"
	"github.com/oguzkzlts/go-stream-processor/internal/stream"
)

// Requirement: Graceful Shutdown with In-Flight Events Flushed
func TestDispatcher_GracefulShutdown(t *testing.T) {
	mockStore := store.NewMockStore()
	hub := stream.NewHub()

	// Set a massive flush interval (1 hour) so it never flushes naturally
	dispatcher := pipeline.NewDispatcher(mockStore, hub, 1*time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	dispatcher.Start(ctx)

	// Route an event into the dispatcher (it gets trapped in the buffer)
	dispatcher.Route("m-1", model.EnrichedEvent{MatchID: "m-1", GameTS: 100})

	// Verify nothing has been saved yet
	if mockStore.GetSavedCount() != 0 {
		t.Fatalf("Store should be empty before shutdown")
	}

	// ACTION: Trigger Graceful Shutdown!
	cancel()

	// Give the goroutines a fraction of a millisecond to process the context cancellation
	time.Sleep(150 * time.Millisecond)

	// Assert that the cancellation forcefully flushed the trapped event
	if mockStore.GetSavedCount() != 1 {
		t.Errorf("Expected 1 event in store after graceful shutdown flush, got %d", mockStore.GetSavedCount())
	}
}

// Requirement: Concurrency Edge-Case (Slow Subscriber / Back-Pressure)
func TestHub_SlowSubscriberDropsEventsGracefully(t *testing.T) {
	hub := stream.NewHub()

	// Subscribe a client with a tiny channel buffer of exactly 2
	clientChan := make(chan []model.EnrichedEvent, 2)
	hub.Subscribe("m-1", clientChan)

	// Simulate a massive spike of traffic (5 batches) sent to the hub
	// The client is "slow" because we are NOT reading from clientChan in this test
	for i := 0; i < 5; i++ {
		hub.Broadcast("m-1", []model.EnrichedEvent{{MatchID: "m-1", GameTS: int64(i)}})
	}

	// Verify the back-pressure handling
	// The channel should contain exactly 2 items (its capacity), and the remaining 3
	// should have been safely dropped inside the 'default' block of your Broadcast method.
	if len(clientChan) != 2 {
		t.Errorf("Expected client channel to be at max capacity (2), got %d", len(clientChan))
	}

	// Read the two events that successfully made it
	batch1 := <-clientChan
	batch2 := <-clientChan

	if batch1[0].GameTS != 0 || batch2[0].GameTS != 1 {
		t.Errorf("Expected to receive the first two events before the buffer filled up")
	}
}
