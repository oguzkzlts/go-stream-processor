package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/oguzkzlts/go-stream-processor/api/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Shared client with connection pooling to prevent ephemeral port exhaustion
var sharedClient = &http.Client{
	Transport: &http.Transport{
		MaxIdleConns:        1000,
		MaxIdleConnsPerHost: 1000,
		IdleConnTimeout:     90 * time.Second,
	},
	Timeout: 10 * time.Second,
}

func main() {
	const totalRequests = 200000
	const concurrency = 100
	const numMatches = 20
	expectedEvents := totalRequests

	// Generate 20 unique match IDs
	matchIDs := make([]string, numMatches)
	for i := 0; i < numMatches; i++ {
		matchIDs[i] = fmt.Sprintf("stress-test-match-%d", i)
	}

	var totalErrors int64
	latencyCollector := make(chan []time.Duration, concurrency)
	subscriberCountChan := make(chan int, 1)

	fmt.Printf("Starting Stress Test: %d requests across %d matches with %d concurrency\n", totalRequests, numMatches, concurrency)

	// Start subscriber in background with a fail-safe context
	subCtx, cancelSubscriber := context.WithCancel(context.Background())
	defer cancelSubscriber()
	go startGRPCSubscriber(subCtx, matchIDs, expectedEvents, subscriberCountChan)

	// Brief wait for gRPC to establish connection
	time.Sleep(2 * time.Second)

	var wg sync.WaitGroup
	publishStart := time.Now()

	for c := 0; c < concurrency; c++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			localLatencies := make([]time.Duration, 0, totalRequests/concurrency)

			for i := 0; i < totalRequests/concurrency; i++ {
				mID := matchIDs[(workerID+i)%numMatches]
				payload := generateGzipPayload(mID)

				// Create a new request to allow custom header injection
				req, err := http.NewRequest("POST", "http://localhost:8080/ingest", bytes.NewReader(payload))
				if err != nil {
					atomic.AddInt64(&totalErrors, 1)
					continue
				}

				// Set the correct headers for production-ready ingestion
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Content-Encoding", "gzip")

				reqStart := time.Now()
				// Execute the request using the shared pooled client
				resp, err := sharedClient.Do(req)

				if err != nil {
					atomic.AddInt64(&totalErrors, 1)
					continue
				}

				// Handle response and metrics
				if resp.StatusCode == http.StatusAccepted {
					localLatencies = append(localLatencies, time.Since(reqStart))
				} else {
					// Log non-202 status codes to help debug (e.g., 415 or 400)
					atomic.AddInt64(&totalErrors, 1)
				}

				// Always drain and close the body to reuse the TCP connection
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
			latencyCollector <- localLatencies
		}(c)
	}

	// Close collector once publishers are done
	go func() {
		wg.Wait()
		close(latencyCollector)
	}()

	// Aggregate latencies without global mutex contention
	var latencies []time.Duration
	for l := range latencyCollector {
		latencies = append(latencies, l...)
	}

	publishDuration := time.Since(publishStart)
	fmt.Println("Publishing finished. Waiting for subscriber to reach expected count...")

	// Fail-safe exit mechanism
	var receivedCount int
	select {
	case receivedCount = <-subscriberCountChan:
		fmt.Println("Subscriber reached expected count or finished naturally.")
	case <-time.After(300 * time.Second):
		fmt.Println("TIMEOUT: Subscriber failed to catch up. Forcing exit.")
		cancelSubscriber()
		receivedCount = <-subscriberCountChan
	}

	endToEndDuration := time.Since(publishStart)

	// Metrics Calculation
	actualCount := len(latencies)
	if actualCount == 0 {
		fmt.Println("No successful requests recorded.")
		return
	}

	slices.Sort(latencies)
	minLat := latencies[0]
	maxLat := latencies[len(latencies)-1]
	p50 := latencies[int(float64(actualCount)*0.50)]
	p95 := latencies[int(float64(actualCount)*0.95)]
	p99 := latencies[int(float64(actualCount)*0.99)]

	var sumLat time.Duration
	for _, l := range latencies {
		sumLat += l
	}
	avgLat := sumLat / time.Duration(actualCount)

	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	fmt.Println("\n--- Test Results ---")
	fmt.Printf("Total Requests Sent:    %d\n", totalRequests)
	fmt.Printf("Ingest Success Count:   %d (%.2f%%)\n", actualCount, float64(actualCount)/float64(totalRequests)*100)
	fmt.Printf("gRPC Received Count:    %d (%.2f%%)\n", receivedCount, float64(receivedCount)/float64(totalRequests)*100)
	fmt.Println()
	fmt.Printf("Publish Duration:       %v\n", publishDuration)
	fmt.Printf("End-to-End Duration:    %v\n", endToEndDuration)
	fmt.Printf("Throughput:             %.2f req/sec\n", float64(actualCount)/publishDuration.Seconds())
	fmt.Println()
	fmt.Printf("Latency P50:            %v\n", p50)
	fmt.Printf("Latency P95:            %v\n", p95)
	fmt.Printf("Latency P99:            %v\n", p99)
	fmt.Printf("Latency Min:            %v\n", minLat)
	fmt.Printf("Latency Max:            %v\n", maxLat)
	fmt.Printf("Latency Avg:            %v\n", avgLat)
	fmt.Println()
	fmt.Printf("Errors (Drops/Network): %d\n", atomic.LoadInt64(&totalErrors))
	fmt.Printf("Memory Usage (Alloc):   %d MB\n", m.Alloc/1024/1024)
}

func startGRPCSubscriber(ctx context.Context, matchIDs []string, expected int, countChan chan int) {
	conn, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Printf("[gRPC] connection failed: %v\n", err)
		countChan <- 0
		return
	}
	defer conn.Close()

	client := pb.NewEventStreamClient(conn)
	// Propagate context to handle stream-level cancellation
	stream, err := client.StreamEvents(ctx)
	if err != nil {
		fmt.Printf("[gRPC] stream open failed: %v\n", err)
		countChan <- 0
		return
	}

	// Subscribe to all match IDs on the same stream
	for _, id := range matchIDs {
		_ = stream.Send(&pb.SubscribeRequest{
			Action:  pb.SubscribeRequest_SUBSCRIBE,
			MatchId: id,
		})
	}

	fmt.Printf("[gRPC] subscribed to %d matches\n", len(matchIDs))
	count := 0
	batchChan := make(chan *pb.EventBatch)
	errChan := make(chan error, 1)

	// Non-blocking Recv() loop
	go func() {
		for {
			batch, err := stream.Recv()
			if err != nil {
				errChan <- err
				return
			}
			batchChan <- batch
		}
	}()

	for {
		select {
		case <-ctx.Done():
			countChan <- count
			return
		case err := <-errChan:
			fmt.Printf("[gRPC] stream ended: %v\n", err)
			countChan <- count
			return
		case batch := <-batchChan:
			count += len(batch.GetEvents())
			if count%50000 == 0 {
				fmt.Printf("[gRPC] Progress: %d events received\n", count)
			}
			if count >= expected {
				countChan <- count
				return
			}
		}
	}
}

func generateGzipPayload(id string) []byte {
	// JSON payload requirement
	data := fmt.Sprintf(`[{"match_id":"%s","timestamp":%d,"action":"stress"}]`, id, time.Now().UnixNano())
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	_, _ = gw.Write([]byte(data))
	_ = gw.Close()
	return buf.Bytes()
}
