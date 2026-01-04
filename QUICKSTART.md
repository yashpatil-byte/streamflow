# StreamFlow Quick Start Guide

Get up and running with StreamFlow in 5 minutes!

## Prerequisites

- Go 1.21 or higher
- Basic understanding of stream processing concepts

## Installation

```bash
# Clone the repository
git clone https://github.com/yourusername/streamflow.git
cd streamflow

# Download dependencies
go mod download
```

## Your First Pipeline

Create a file `my_first_pipeline.go`:

```go
package main

import (
    "fmt"
    "streamflow/pkg/event"
    "streamflow/pkg/sink"
    "streamflow/pkg/source"
    "streamflow/pkg/stream"
    "time"
)

func main() {
    // Create a data source (10 events per second for 5 seconds)
    src := source.NewGeneratorSource(10, 5*time.Second)

    // Build the pipeline
    pipeline := stream.NewStream(src).
        // Keep only events with value > 50
        Filter(func(evt *event.Event) bool {
            return evt.Value["value"].(int) > 50
        }).
        // Double the value
        Map(func(evt *event.Event) *event.Event {
            evt.Value["doubled"] = evt.Value["value"].(int) * 2
            return evt
        }).
        // Print to console
        Sink(sink.NewStdoutSink())

    // Run the pipeline
    fmt.Println("Starting pipeline...")
    if err := pipeline.Run(); err != nil {
        fmt.Printf("Error: %v\n", err)
    }
    fmt.Println("Pipeline completed!")
}
```

Run it:

```bash
go run my_first_pipeline.go
```

## What Just Happened?

1. **Source**: Generated 50 events (10/sec × 5 seconds)
2. **Filter**: Kept only events where `value > 50` (~25 events)
3. **Map**: Doubled each value
4. **Sink**: Printed results to stdout

## Next Steps

### Example 2: Windowed Aggregation

Count events per 5-second window:

```go
package main

import (
    "fmt"
    "streamflow/pkg/event"
    "streamflow/pkg/operator"
    "streamflow/pkg/source"
    "streamflow/pkg/window"
    "time"
)

func main() {
    src := source.NewGeneratorSource(50, 20*time.Second)

    // Create windowed stream
    assigner := window.NewTumblingWindowAssigner(5 * time.Second)
    windowed := operator.NewWindowedStream(assigner, 5*time.Second)

    eventCh := make(chan *event.Event, 100)
    go src.Start(eventCh)

    go func() {
        for evt := range eventCh {
            windowed.AddEvent(evt)
        }
    }()

    resultCh := make(chan *event.Event, 10)
    go windowed.Aggregate(operator.Count(), resultCh)

    timeout := time.After(20 * time.Second)
    for {
        select {
        case result := <-resultCh:
            fmt.Printf("Window: %d events\n", result.Value["count"])
        case <-timeout:
            return
        }
    }
}
```

### Example 3: File Processing

Process JSON lines from a file:

```bash
# Create sample data
echo '{"user": "alice", "amount": 100}' > data.jsonl
echo '{"user": "bob", "amount": 200}' >> data.jsonl
echo '{"user": "alice", "amount": 50}' >> data.jsonl
```

```go
src := source.NewFileSource("data.jsonl")

pipeline := stream.NewStream(src).
    Filter(func(evt *event.Event) bool {
        return evt.Value["amount"].(float64) > 75
    }).
    Map(func(evt *event.Event) *event.Event {
        evt.Value["tax"] = evt.Value["amount"].(float64) * 0.1
        return evt
    }).
    Sink(sink.NewFileSink("processed.jsonl"))

pipeline.Run()
```

## Running Examples

```bash
# Simple pipeline
make example-simple

# Analytics pipeline
make example-analytics

# Windowed aggregation
make example-windowed
```

## Running Benchmarks

```bash
make benchmark
```

Expected output:
```
=== StreamFlow Benchmark ===

Test 1: Raw Throughput (100K events/sec for 10s)
  Events processed: 1000000
  Duration: 5.2s
  Throughput: 192307.69 events/sec
  ...
```

## Common Patterns

### Pattern 1: ETL Pipeline
```go
source.NewFileSource("raw.jsonl").
    Map(transform).
    Filter(validate).
    Sink(sink.NewFileSink("clean.jsonl"))
```

### Pattern 2: Real-Time Analytics
```go
source.NewKafkaSource(brokers, "events", "group").
    Window(window.NewTumblingWindow(60*time.Second)).
    Aggregate(operator.Count()).
    Sink(sink.NewKafkaSink(brokers, "metrics"))
```

### Pattern 3: Data Enrichment
```go
stream.NewStream(src).
    Map(func(evt *event.Event) *event.Event {
        // Enrich with external data
        evt.Value["enriched"] = lookupData(evt.Key)
        return evt
    }).
    Sink(sink)
```

## Troubleshooting

### "No events in output"
- Check your filter conditions
- Verify source is producing events
- Add debug prints: `fmt.Println(evt)`

### "Out of memory"
- Reduce buffer sizes in channels
- Add backpressure: `backpressure.NewRateLimiter(maxRate, burst)`

### "Slow performance"
- Use parallel executor: `executor.NewExecutor(4)`
- Profile with pprof
- Check sink performance

## Next: Read the Full Docs

- [Architecture](README.md#architecture)
- [API Reference](README.md#api-reference)
- [Examples](examples/)
- [Performance Tuning](README.md#performance)

Happy streaming! 🌊

