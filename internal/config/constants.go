package config

import "time"

const (
	MaxIngestBodySize = 1024 * 1024 // 1 MB limit for GZIP batches
	WorkerPoolSize    = 64          // Balanced to reduce Dispatcher lock contention
	IngestChanSize    = 5000        // Buffer for incoming raw batches
	OutChanSize       = 5000        // Buffer for flushed batches ready for storage/broadcast

	// DelayAllowed is the "Lag Tolerance" for late regional events
	DelayAllowed = 2 * time.Second

	// DelayAllowedForced is the "Lag Tolerance" for forced flush if no higher timestamps arrivce
	DelayAllowedForced = 3 * time.Second

	// FlushInterval is how often the buffer ticker checks the watermark
	FlushInterval = 500 * time.Millisecond

	// MatchTTL is how long we keep a match buffer in memory after the last event
	MatchTTL = 2 * time.Minute
	// CleanupInterval is how often the janitor scans for idle matches
	CleanupInterval = 1 * time.Minute

	MaxStorageRetries = 3
	InitialBackoff    = 50 * time.Millisecond

	GRPCClientBufferSize = 1000 // Buffer per gRPC subscriber channel
)
