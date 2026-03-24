.PHONY: proto build run test clean

# Generate gRPC and Protobuf code
proto:
	protoc --go_out=. --go_opt=paths=source_relative \
	--go-grpc_out=. --go-grpc_opt=paths=source_relative \
	api/proto/event_stream.proto
	@echo "Protobuf files generated successfully!"

# Build the server binary
build:
	go build -o bin/xtreamserver ./cmd/server

# Run the server locally
run: build
	./bin/xtreamserver

# Run the test suite
test:
	go test -v -race ./...

# Clean up generated binaries
clean:
	rm -rf bin/