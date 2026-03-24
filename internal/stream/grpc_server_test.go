package stream

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	pb "github.com/oguzkzlts/go-stream-processor/api/proto"
	"google.golang.org/grpc/metadata"
)

type fakeEventStream struct {
	ctx    context.Context
	recvCh chan *pb.SubscribeRequest

	mu   sync.Mutex
	sent []*pb.EventBatch
}

func (f *fakeEventStream) Context() context.Context {
	return f.ctx
}

func (f *fakeEventStream) Send(batch *pb.EventBatch) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent = append(f.sent, batch)
	return nil
}

func (f *fakeEventStream) Recv() (*pb.SubscribeRequest, error) {
	select {
	case <-f.ctx.Done():
		return nil, f.ctx.Err()
	case req, ok := <-f.recvCh:
		if !ok {
			return nil, io.EOF
		}
		return req, nil
	}
}

func (f *fakeEventStream) SetHeader(metadata.MD) error  { return nil }
func (f *fakeEventStream) SendHeader(metadata.MD) error { return nil }
func (f *fakeEventStream) SetTrailer(metadata.MD)       {}
func (f *fakeEventStream) SendMsg(any) error            { return nil }
func (f *fakeEventStream) RecvMsg(any) error            { return nil }

func TestStreamEvents_CleansUpSubscriptionsOnContextCancel(t *testing.T) {
	hub := NewHub()
	server := NewEventServer(hub)

	ctx, cancel := context.WithCancel(context.Background())
	stream := &fakeEventStream{
		ctx:    ctx,
		recvCh: make(chan *pb.SubscribeRequest, 1),
	}
	stream.recvCh <- &pb.SubscribeRequest{
		Action:  pb.SubscribeRequest_SUBSCRIBE,
		MatchId: "m-1",
	}

	done := make(chan error, 1)
	go func() {
		done <- server.StreamEvents(stream)
	}()

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		hub.mu.RLock()
		_, exists := hub.subs["m-1"]
		hub.mu.RUnlock()
		if exists {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected nil error on canceled stream, got %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("StreamEvents did not return after context cancellation")
	}

	hub.mu.RLock()
	defer hub.mu.RUnlock()
	if len(hub.subs) != 0 {
		t.Fatalf("expected subscriptions to be cleaned up, got %#v", hub.subs)
	}
}
