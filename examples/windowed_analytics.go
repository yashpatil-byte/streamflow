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
	// Windowed analytics example
	fmt.Println("=== Windowed Analytics Example ===")

	// Generate events for 30 seconds
	src := source.NewGeneratorSource(50, 30*time.Second) // 50 events/sec

	// Create windowed stream
	assigner := window.NewTumblingWindowAssigner(5 * time.Second)
	windowed := operator.NewWindowedStream(assigner, 5*time.Second)

	// Start source
	eventCh := make(chan *event.Event, 100)
	go src.Start(eventCh)

	// Collect events into windows
	go func() {
		for evt := range eventCh {
			evt.Value["count"] = 1
			windowed.AddEvent(evt)
		}
	}()

	// Aggregate windows
	resultCh := make(chan *event.Event, 10)
	go windowed.Aggregate(operator.Count(), resultCh)

	// Print results for 30 seconds
	timeout := time.After(30 * time.Second)
	fmt.Println("Counting events per 5-second window...")

	for {
		select {
		case result := <-resultCh:
			windowStart := result.Value["window_start"].(int64)
			windowEnd := result.Value["window_end"].(int64)
			count := result.Value["count"].(int)
			fmt.Printf("Window [%d - %d]: %d events\n",
				windowStart, windowEnd, count)
		case <-timeout:
			fmt.Println("Windowed analytics completed")
			return
		}
	}
}

