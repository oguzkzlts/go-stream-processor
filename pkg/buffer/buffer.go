package buffer

import (
	"cmp"
	"github.com/oguzkzlts/go-stream-processor/internal/config"
	"github.com/oguzkzlts/go-stream-processor/internal/telemetry"
	"slices"
	"sync"
	"time"
)

// EventBuffer is a generic, thread-safe buffering component
// that accumulates, orders and periodically flushes events
type EventBuffer[T any] struct {
	mu           sync.Mutex
	events       []T
	out          chan<- []T
	getTime      func(T) int64 // Extracts the timestamp from the generic type
	getArrival   func(T) time.Time
	stop         chan struct{}
	stopOnce     sync.Once
	done         chan struct{}
	flushIntv    time.Duration
	maxEventTime int64 // Highest game_timestamp
	delayAllowed int64 // Lag tolerance (in nanoseconds)

}

// NewEventBuffer initializes and starts the background flush ticker for the buffer.
func NewEventBuffer[T any](out chan<- []T, getTime func(T) int64, getArrival func(T) time.Time, delayAllowed time.Duration, flushInterval time.Duration) *EventBuffer[T] {
	eb := &EventBuffer[T]{
		events:       make([]T, 0),
		out:          out,
		getTime:      getTime,
		getArrival:   getArrival,
		delayAllowed: delayAllowed.Nanoseconds(),
		stop:         make(chan struct{}),
		done:         make(chan struct{}),
		flushIntv:    flushInterval,
	}
	go eb.tickerLoop()
	return eb
}

// Add safely appends an event to the buffer's internal memory.
func (eb *EventBuffer[T]) Add(event T) {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	eventTime := eb.getTime(event)

	if eb.maxEventTime > 0 && eventTime < (eb.maxEventTime-eb.delayAllowed) {
		// Note: Ensure you pass the MatchID into the generic buffer or
		// extract it from the type T if possible to satisfy the label.
		telemetry.EventsLateTotal.Inc()
	}

	if eventTime > eb.maxEventTime {
		eb.maxEventTime = eventTime
	}
	eb.events = append(eb.events, event)
}

// tickerLoop runs in the background, triggering the time-window flush.
func (eb *EventBuffer[T]) tickerLoop() {
	defer close(eb.done)

	ticker := time.NewTicker(eb.flushIntv)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			eb.flush()
		case <-eb.stop:
			eb.flush() // Ensure in-flight events are flushed on shutdown
			return
		}
	}
}

// flush locks the buffer, sorts the contents, and sends them downstream.
func (eb *EventBuffer[T]) flush() {
	eb.mu.Lock()

	if len(eb.events) == 0 {
		eb.mu.Unlock()
		return
	}

	// The Watermark: Anything older than this is "safe" to send
	watermark := eb.maxEventTime - eb.delayAllowed
	now := time.Now()
	// Fallback:(If no newer events come) Anything older than this is safe to force send
	forceFlushThreshold := config.DelayAllowedForced

	var toFlush []T
	var remaining []T

	for _, e := range eb.events {
		if eb.getTime(e) <= watermark || now.Sub(eb.getArrival(e)) > forceFlushThreshold {
			toFlush = append(toFlush, e)
		} else {
			remaining = append(remaining, e)
		}
	}
	eb.events = remaining
	eb.mu.Unlock()

	if len(toFlush) == 0 {
		return
	}
	// Sort the events that met the age requirement
	slices.SortFunc(toFlush, func(a, b T) int {
		return cmp.Compare(eb.getTime(a), eb.getTime(b))
	})
	eb.out <- toFlush
}

// Close signals the ticker loop to perform one final flush and terminate.
func (eb *EventBuffer[T]) Close() {
	eb.stopOnce.Do(func() {
		close(eb.stop)
	})
	<-eb.done
}
