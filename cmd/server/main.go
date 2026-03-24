package main

import (
	"context"
	"errors"
	"github.com/oguzkzlts/go-stream-processor/internal/config"
	"github.com/oguzkzlts/go-stream-processor/internal/telemetry"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	pb "github.com/oguzkzlts/go-stream-processor/api/proto"
	"github.com/oguzkzlts/go-stream-processor/internal/model"
	"github.com/oguzkzlts/go-stream-processor/internal/pipeline"
	"github.com/oguzkzlts/go-stream-processor/internal/store"
	"github.com/oguzkzlts/go-stream-processor/internal/stream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	// Setup Logging
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	slog.Info("Starting xtreamStream server...")

	// Telemetry
	tp, _ := telemetry.InitTracer()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := telemetry.ShutdownTracer(tp, ctx); err != nil {
			slog.Error("Failed to flush traces during shutdown", "error", err)
		}
	}()

	// Initialize Core Pipeline
	mockStore := store.NewMockStore()
	hub := stream.NewHub()
	dispatcher := pipeline.NewDispatcher(mockStore, hub, config.FlushInterval)

	dispatchCtx, cancelDispatcher := context.WithCancel(context.Background())
	dispatcherDone := dispatcher.Start(dispatchCtx)

	ingestChan := make(chan model.RawBatch, config.IngestChanSize)
	workersDone := pipeline.StartWorkers(dispatchCtx, config.WorkerPoolSize, ingestChan, dispatcher)

	// Start Servers
	grpcServer := startGRPCServer(hub, ":50051")
	httpServer := startHTTPServer(ingestChan, ":8080")

	//  Wait for Shutdown Signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	slog.Info("Shutdown signal received. Executing graceful shutdown sequence...")

	// Graceful Shutdown Sequence
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		slog.Error("HTTP server forced to shutdown", "error", err)
	}

	close(ingestChan)
	select {
	case <-workersDone:
		slog.Info("Step 3: Workers finished successfully.")
	case <-shutdownCtx.Done():
		slog.Warn("Step 3: Workers timed out. Moving to next step.")
	}

	cancelDispatcher()
	select {
	case <-dispatcherDone:
		slog.Info("Dispatcher finished flushing all events.")
	case <-shutdownCtx.Done():
		slog.Error("Shutdown timed out before Dispatcher could finish.")
	}
	grpcServer.GracefulStop()
	slog.Info("Server stopped cleanly.", "total_events_safely_stored", mockStore.GetSavedCount())
}

// startGRPCServer isolates the gRPC configuration and starts the listener
func startGRPCServer(hub *stream.Hub, port string) *grpc.Server {
	lis, err := net.Listen("tcp", port)
	if err != nil {
		slog.Error("Failed to listen on gRPC port", "error", err)
		os.Exit(1)
	}

	grpcServer := grpc.NewServer()
	eventServer := stream.NewEventServer(hub)
	pb.RegisterEventStreamServer(grpcServer, eventServer)
	reflection.Register(grpcServer)

	go func() {
		slog.Info("gRPC EventStream Server listening", "port", port)
		if err := grpcServer.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			slog.Error("gRPC server failed", "error", err)
		}
	}()

	return grpcServer
}

// startHTTPServer isolates the HTTP routing configuration and starts the listener
func startHTTPServer(ingestChan chan<- model.RawBatch, port string) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/ingest", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "Failed to read body", http.StatusBadRequest)
			return
		}
		defer r.Body.Close()

		select {
		case ingestChan <- model.RawBatch{
			Payload:     body,
			ArrivalTime: time.Now(),
		}:
			w.WriteHeader(http.StatusAccepted)
		default:
			// If channel is full or shutdown has begun
			http.Error(w, "Server overloaded or shutting down", http.StatusServiceUnavailable)
		}
	})

	mux.Handle("/metrics", promhttp.Handler())

	httpServer := &http.Server{
		Addr:    port,
		Handler: mux,
	}

	go func() {
		slog.Info("HTTP Ingest Server listening", "port", port)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("HTTP server failed", "error", err)
		}
	}()

	return httpServer
}
