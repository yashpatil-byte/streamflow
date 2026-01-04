.PHONY: all build test benchmark run docker clean

# Build the main application
build:
	go build -o bin/streamflow ./cmd/streamflow

# Run all tests
test:
	go test -v ./tests/...

# Run tests with coverage
test-coverage:
	go test -cover ./tests/...

# Run benchmarks
benchmark:
	go run benchmarks/benchmark.go

# Run example pipelines
example-simple:
	go run examples/simple_pipeline.go

example-analytics:
	go run examples/analytics_pipeline.go

example-windowed:
	go run examples/windowed_analytics.go

# Run the main application
run:
	go run cmd/streamflow/main.go

# Docker commands
docker-build:
	docker build -t streamflow:latest .

docker-run:
	docker run -p 9090:9090 streamflow:latest

docker-compose-up:
	docker-compose up -d

docker-compose-down:
	docker-compose down

# Development
deps:
	go mod download
	go mod tidy

fmt:
	go fmt ./...

lint:
	golangci-lint run

# Clean build artifacts
clean:
	rm -rf bin/
	rm -f *.db
	rm -f *.wal

# Initialize project
init:
	go mod init streamflow
	go mod tidy

# Run all checks before commit
pre-commit: fmt test
	@echo "✅ Pre-commit checks passed"

# Show help
help:
	@echo "StreamFlow Makefile Commands:"
	@echo ""
	@echo "  make build              - Build the application"
	@echo "  make test               - Run all tests"
	@echo "  make test-coverage      - Run tests with coverage"
	@echo "  make benchmark          - Run performance benchmarks"
	@echo "  make example-simple     - Run simple pipeline example"
	@echo "  make example-analytics  - Run analytics pipeline example"
	@echo "  make example-windowed   - Run windowed analytics example"
	@echo "  make run                - Run the main application"
	@echo "  make docker-build       - Build Docker image"
	@echo "  make docker-run         - Run in Docker container"
	@echo "  make docker-compose-up  - Start multi-worker cluster"
	@echo "  make clean              - Clean build artifacts"
	@echo "  make help               - Show this help message"

