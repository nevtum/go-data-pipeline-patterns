.PHONY: all test bench benchmem clean help

# Default target
all: test

# Run all unit tests
test:
	go test -v ./...

# Run all benchmarks
bench:
	go test -bench=. ./...

# Run benchmarks with memory allocation stats
benchmem:
	go test -bench=. -benchmem ./...

# Run tests with coverage
cover:
	go test -cover ./...

# Generate and display detailed coverage report
coverhtml:
	go test -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out

# Clean generated files
clean:
	rm -f coverage.out

# Display help
help:
	@echo "Available targets:"
	@echo "  make test      - Run all unit tests"
	@echo "  make bench     - Run all benchmarks"
	@echo "  make benchmem  - Run benchmarks with memory stats"
	@echo "  make cover     - Run tests with coverage"
	@echo "  make coverhtml - Generate HTML coverage report"
	@echo "  make clean     - Remove generated files"
	@echo "  make help      - Display this help message"
