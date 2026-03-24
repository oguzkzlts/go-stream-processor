## xtreamStream

A high-throughput, concurrent service for ingesting, ordering, and routing real-time game events. Built with Go 1.25
 
### Architecture Overview

xtreamStream utilizes a multi-stage pipeline built on goroutines and buffered channels to separate I/O boundaries from CPU-heavy processing:

    Ingest (Fast-Accept): The /ingest HTTP endpoint accepts GZIP JSON batches, tags the server arrival time, and immediately pushes to an ingestion channel to free the connection.
    Worker Pool: A pool of workers decompresses and parses payloads. Events are converted to a compact binary format (Protobuf) once at the boundary to save bandwidth.
    Event-Time Watermarking: Events are routed to a match-ID specific EventBuffer[T]. This buffer uses Event-Time Watermarking to order events by their original game_timestamp, ensuring regional shard jitter does not break global ordering.
    Memory Janitor: A background janitor periodically evicts idle match buffers after 2 minutes of inactivity, preventing memory leaks in high-match-count environments.
    Fan-Out Dispatcher: Routes sorted batches to durability (mock object store) and delivery (gRPC hub).
    Delivery & Back-Pressure: Internal clients subscribe via bidirectional gRPC EventStream. Slow subscribers trigger local drops (tracked via Prometheus) to prevent pipeline stalls.
    Observability: Integrated with OpenTelemetry for end-to-end tracing and Prometheus for pipeline-wide metrics (ingest-to-delivery).
### Directory Structure

    .
    ├── cmd/server/          # Main entry point, wiring, and graceful shutdown
    ├── cmd/loadgen/         # Load test
    ├── api/proto/           # Protobuf definitions (binary format & gRPC service)
    ├── internal/
    │   ├── config/          
    │   ├── ingest/          # HTTP ingestion handlers
    │   ├── pipeline/        # Workers, routing, and fan-out dispatcher
    │   ├── stream/          # gRPC delivery and back-pressure logic
    │   ├── store/           # Mock object storage persistence
    │   ├── model/           # Shared domain structs
    │   └── telemetry/       # OpenTelemetry and Prometheus setup
    ├── pkg/buffer/          # Generic, type-safe buffering and sorting component
    ├── docker-compose.yml   # Compose file for service + Prometheus
    ├── Dockerfile
    ├── Makefile    
    ├── go.mod
    └── README.md

### Setup & Execution

    Prerequisites: Go 1.25, protoc, Docker Compose.

1. Generate Protobufs

        make proto

2. Run Tests:
   Executes the test suite, including correct ordering, graceful shutdown flushes, slow-subscriber edge cases and load test.

        go test -v -race ./...
        go run cmd/loadgen/main.go
3. Run Locally (Observability Stack):
    Spins up the xtreamStream service and a Prometheus instance for metric scraping.

        docker-compose up --build
    
4. Benchmarks & Load Testing

       bash scripts/loadtest.sh

### Test Result

Scenario: 200,000 requests (1 event per request) across 20 matches with 100 concurrent requesters.

| Metric                   | Result       | Result        |
|--------------------------|--------------|---------------|
| Total Batches            | 20,000       | 200,000       |
| Concurrency of Requests  | 10           | 100           |
| Throughput (Req/sec)     | 4856.85      | 7804.25       |
| Min Latency              | 223.125µs    | 221.959µs     |
| Avarage Latency          | 1.440296ms   | 11.446823ms   |
| Max Latency              | 15.599709ms  | 73.870292ms   |
| P50 Latency (Ingest)     | 1.140917ms   | 10.409042ms   |
| P95 Latency (Ingest)     | 3.431125ms   | 24.72775ms    |
| P99 Latency (Ingest)     | 5.457459ms   | 34.707291ms   |
| Memory Usage             | 3 MB         | 4 MB          |
| Publish Duration         | 4.117896875s | 25.627069625s |
| End-to-End Duration      | 7.74865775s  | 29.2622555s   | 
