package store

import (
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/oguzkzlts/go-stream-processor/internal/model"
)

// MockStore simulates an external object storage system.
type MockStore struct {
	// Use atomic counter for thread-safe increments across concurrent dispatcher flushes
	savedCount    atomic.Int64
	ProcessedChan chan time.Time // Send the ArrivalTime of the last event in each batch here
}

// NewMockStore creates a new instance of the mock storage layer.
func NewMockStore() *MockStore {
	return &MockStore{}
}

// SaveBatch implements the pipeline.StorageSink interface.
// It simulates network latency and "persists" the binary data.
func (m *MockStore) SaveBatch(batch []model.EnrichedEvent) error {
	if len(batch) == 0 {
		return nil
	}

	// Simulate network I/O latency to an external object store (10ms)
	time.Sleep(10 * time.Millisecond)

	// For the mock implementation, just increment the counter and log it.
	m.savedCount.Add(int64(len(batch)))

	// Using slog.Debug so we don't spam the console in production,
	// but can easily turn it on if SREs need to trace storage writes.
	slog.Debug("Batch saved to mock object store",
		"match_id", batch[0].MatchID,
		"event_count", len(batch),
		"total_saved_so_far", m.savedCount.Load(),
	)

	return nil
}

// GetSavedCount returns the total number of events successfully persisted.
func (m *MockStore) GetSavedCount() int64 {
	return m.savedCount.Load()
}
