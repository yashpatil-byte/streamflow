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
	// Real-time analytics: Process page view events
	fmt.Println("=== Analytics Pipeline Example ===")

	// Generate synthetic page view events
	src := source.NewGeneratorSource(100, 10*time.Second) // 100 events/sec for 10s

	pipeline := stream.NewStream(src).
		// Add page metadata
		Map(func(evt *event.Event) *event.Event {
			id := evt.Value["id"].(int)
			pages := []string{"/home", "/product/123", "/product/456", "/checkout", "/about"}
			evt.Key = pages[id%len(pages)]
			evt.Value["page"] = evt.Key
			evt.Value["user_id"] = fmt.Sprintf("user_%d", id%20)
			return evt
		}).
		// Only count product pages
		Filter(func(evt *event.Event) bool {
			page := evt.Value["page"].(string)
			return len(page) > 8 && page[:8] == "/product"
		}).
		// Add view count
		Map(func(evt *event.Event) *event.Event {
			evt.Value["view_count"] = 1
			fmt.Printf("Product view: %s by %s\n", evt.Value["page"], evt.Value["user_id"])
			return evt
		}).
		Sink(sink.NewStdoutSink())

	fmt.Println("Starting analytics pipeline...")
	if err := pipeline.Run(); err != nil {
		fmt.Printf("Error: %v\n", err)
	}
	fmt.Println("Analytics pipeline completed")
}

