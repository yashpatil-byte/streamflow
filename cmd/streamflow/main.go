package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"streamflow/pkg/event"
	"streamflow/pkg/sink"
	"streamflow/pkg/source"
	"streamflow/pkg/stream"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	fmt.Println("🌊 StreamFlow - Real-Time Stream Processing Engine")
	fmt.Println("==================================================")

	// Start metrics server
	go func() {
		http.Handle("/metrics", promhttp.Handler())
		port := os.Getenv("METRICS_PORT")
		if port == "" {
			port = "9090"
		}
		fmt.Printf("📊 Metrics server running on :%s/metrics\n", port)
		if err := http.ListenAndServe(":"+port, nil); err != nil {
			log.Printf("Metrics server error: %v\n", err)
		}
	}()

	// Run example pipeline
	runExamplePipeline()
}

func runExamplePipeline() {
	fmt.Println("\n🚀 Starting example pipeline...")
	fmt.Println("   - Source: Generator (100 events/sec)")
	fmt.Println("   - Operators: Filter → Map")
	fmt.Println("   - Sink: Stdout")
	fmt.Println()

	src := source.NewGeneratorSource(100, 30*time.Second)

	pipeline := stream.NewStream(src).
		Filter(func(evt *event.Event) bool {
			value := evt.Value["value"].(int)
			return value > 50
		}).
		Map(func(evt *event.Event) *event.Event {
			evt.Value["processed"] = true
			evt.Value["doubled"] = evt.Value["value"].(int) * 2
			return evt
		}).
		Sink(sink.NewStdoutSink())

	if err := pipeline.Run(); err != nil {
		log.Fatalf("Pipeline error: %v", err)
	}

	fmt.Println("\n✅ Pipeline completed successfully")
}

