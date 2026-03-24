package model

import (
	"context"
	"time"
)

// RawBatch represents the compressed payload exactly as it arrived at the server.
type RawBatch struct {
	Payload     []byte
	ArrivalTime time.Time
	Ctx         context.Context // Carries the Span context
}

// EnrichedEvent represents a single parsed event that is ready to be routed to a match-specific buffer.
type EnrichedEvent struct {
	MatchID    string
	GameTS     int64
	ServerTime time.Time
	BinaryData []byte          // The compact on-the-wire format (Protobuf bytes)
	Ctx        context.Context // Carries the Span from Worker to Dispatcher
}
