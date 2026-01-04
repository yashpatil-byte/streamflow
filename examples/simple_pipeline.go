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
	// Create a simple pipeline
	fmt.Println("=== Simple Pipeline Example ===")

	src := source.NewGeneratorSource(10, 5*time.Second) // 10 events/sec for 5s

	pipeline := stream.NewStream(src).
		Filter(func(evt *event.Event) bool {
			// Keep only events where value > 50
			value := evt.Value["value"].(int)
			return value > 50
		}).
		Map(func(evt *event.Event) *event.Event {
			// Double the value
			evt.Value["doubled"] = evt.Value["value"].(int) * 2
			return evt
		}).
		Sink(sink.NewStdoutSink())

	fmt.Println("Starting pipeline...")
	if err := pipeline.Run(); err != nil {
		fmt.Printf("Error: %v\n", err)
	}
	fmt.Println("Pipeline completed")
}

