package main

import (
	"fmt"
	"streamflow/pkg/event"
	"streamflow/pkg/source"
	"streamflow/pkg/stream"
	"sync/atomic"
	"time"
)

// CountingSink counts events without I/O overhead
type CountingSink struct {
	count int64
}

func NewCountingSink() *CountingSink {
	return &CountingSink{}
}

func (c *CountingSink) Write(evt *event.Event) error {
	atomic.AddInt64(&c.count, 1)
	return nil
}

func (c *CountingSink) Close() error {
	return nil
}

func (c *CountingSink) Count() int64 {
	return atomic.LoadInt64(&c.count)
}

func main() {
	fmt.Println("=== StreamFlow Benchmark ===\n")

	// Test 1: Raw throughput
	fmt.Println("Test 1: Raw Throughput (100K events/sec for 10s)")
	testThroughput(100000, 10*time.Second)

	fmt.Println()

	// Test 2: With transformations
	fmt.Println("Test 2: Throughput with Map + Filter (50K events/sec for 10s)")
	testWithTransforms(50000, 10*time.Second)

	fmt.Println()

	// Test 3: High-rate short duration
	fmt.Println("Test 3: High Rate (200K events/sec for 5s)")
	testThroughput(200000, 5*time.Second)
}

func testThroughput(rate int, duration time.Duration) {
	src := source.NewGeneratorSource(rate, duration)
	countingSink := NewCountingSink()

	start := time.Now()

	pipeline := stream.NewStream(src).
		Sink(countingSink)

	pipeline.Run()

	elapsed := time.Since(start)
	count := countingSink.Count()
	throughput := float64(count) / elapsed.Seconds()

	fmt.Printf("  Events processed: %d\n", count)
	fmt.Printf("  Duration: %v\n", elapsed)
	fmt.Printf("  Throughput: %.2f events/sec\n", throughput)
	fmt.Printf("  Avg latency: %.2f µs\n", float64(elapsed.Microseconds())/float64(count))
}

func testWithTransforms(rate int, duration time.Duration) {
	src := source.NewGeneratorSource(rate, duration)
	countingSink := NewCountingSink()

	start := time.Now()

	pipeline := stream.NewStream(src).
		Map(func(evt *event.Event) *event.Event {
			// Simulate some work
			evt.Value["transformed"] = evt.Value["value"].(int) * 2
			return evt
		}).
		Filter(func(evt *event.Event) bool {
			return evt.Value["value"].(int)%2 == 0
		}).
		Map(func(evt *event.Event) *event.Event {
			evt.Value["final"] = evt.Value["transformed"].(int) + 10
			return evt
		}).
		Sink(countingSink)

	pipeline.Run()

	elapsed := time.Since(start)
	count := countingSink.Count()
	throughput := float64(count) / elapsed.Seconds()

	fmt.Printf("  Events processed: %d\n", count)
	fmt.Printf("  Duration: %v\n", elapsed)
	fmt.Printf("  Throughput: %.2f events/sec\n", throughput)
	fmt.Printf("  Avg latency: %.2f µs\n", float64(elapsed.Microseconds())/float64(count))
}

