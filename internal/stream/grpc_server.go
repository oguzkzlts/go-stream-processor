package stream

import (
	"context"
	"errors"
	"github.com/oguzkzlts/go-stream-processor/internal/config"
	"io"
	"log/slog"
	"sync"

	pb "github.com/oguzkzlts/go-stream-processor/api/proto"
	"github.com/oguzkzlts/go-stream-processor/internal/model"
)

// EventServer implements the gRPC EventStream service defined in the Protobuf.
type EventServer struct {
	pb.UnimplementedEventStreamServer
	hub *Hub
}

// NewEventServer creates a new gRPC server instance attached to internal Hub.
func NewEventServer(hub *Hub) *EventServer {
	return &EventServer{
		hub: hub,
	}
}

// StreamEvents handles the bidirectional streaming of subscriptions and event batches.
func (s *EventServer) StreamEvents(stream pb.EventStream_StreamEventsServer) error {
	// Create a dedicated buffered channel for this client connection.
	clientChan := make(chan []model.EnrichedEvent, config.GRPCClientBufferSize)
	done := make(chan struct{})

	// Keep track of what this client subscribes to, so we can clean up if they disconnect unexpectedly.
	var subMu sync.Mutex
	subscribedMatches := make(map[string]struct{})

	defer func() {
		close(done)

		subMu.Lock()
		for matchID := range subscribedMatches {
			s.hub.Unsubscribe(matchID, clientChan)
		}
		subMu.Unlock()

		slog.Info("Cleaned up disconnected gRPC client")
	}()

	sendErrCh := make(chan error, 1)
	go s.forwardBatches(stream.Context(), stream, clientChan, done, sendErrCh)

	recvReqCh := make(chan *pb.SubscribeRequest)
	recvErrCh := make(chan error, 1)
	go s.readSubscriptions(stream.Context(), stream, done, recvReqCh, recvErrCh)

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case err := <-sendErrCh:
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		case err := <-recvErrCh:
			if errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		case req := <-recvReqCh:
			if req == nil {
				continue
			}

			subMu.Lock()
			switch req.Action {
			case pb.SubscribeRequest_SUBSCRIBE:
				s.hub.Subscribe(req.MatchId, clientChan)
				subscribedMatches[req.MatchId] = struct{}{}
			case pb.SubscribeRequest_UNSUBSCRIBE:
				s.hub.Unsubscribe(req.MatchId, clientChan)
				delete(subscribedMatches, req.MatchId)
			}
			subMu.Unlock()
		}
	}
}

func (s *EventServer) forwardBatches(
	ctx context.Context,
	stream pb.EventStream_StreamEventsServer,
	clientChan <-chan []model.EnrichedEvent,
	done <-chan struct{},
	errCh chan<- error,
) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			return
		case batch, ok := <-clientChan:
			if !ok {
				return
			}
			if len(batch) == 0 {
				continue
			}

			// If the connection is already dead, don't bother unmarshalling
			if ctx.Err() != nil {
				return
			}

			// No unmarshal e.BinaryData
			pbBatch := &pb.EventBatch{
				MatchId: batch[0].MatchID,
				Events:  make([][]byte, 0, len(batch)),
			}

			for _, e := range batch {
				pbBatch.Events = append(pbBatch.Events, e.BinaryData)
			}

			if len(pbBatch.Events) == 0 {
				continue
			}

			if err := stream.Send(pbBatch); err != nil {
				slog.Error("Failed to send batch to gRPC client", "error", err)
				select {
				case errCh <- err:
				default:
				}
				return
			}
		}
	}
}

func (s *EventServer) readSubscriptions(
	ctx context.Context,
	stream pb.EventStream_StreamEventsServer,
	done <-chan struct{},
	reqCh chan<- *pb.SubscribeRequest,
	errCh chan<- error,
) {
	defer close(reqCh)

	for {
		req, err := stream.Recv()
		if err != nil {
			select {
			case errCh <- err:
			default:
			}
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-done:
			return
		case reqCh <- req:
		}
	}
}
