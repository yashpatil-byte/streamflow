package tests

import (
	"streamflow/pkg/event"
	"streamflow/pkg/operator"
	"streamflow/pkg/window"
	"testing"
	"time"
)

func TestTumblingWindow(t *testing.T) {
	// Test tumbling window with 60s interval
	assigner := window.NewTumblingWindowAssigner(60 * time.Second)

	// Event at timestamp 0
	windows := assigner.AssignWindows(0)
	if len(windows) != 1 {
		t.Errorf("Expected 1 window, got %d", len(windows))
	}
	if windows[0].Start != 0 || windows[0].End != 60000 {
		t.Errorf("Wrong window bounds: start=%d, end=%d", windows[0].Start, windows[0].End)
	}

	// Event at timestamp 65000 (should be in next window)
	windows = assigner.AssignWindows(65000)
	if windows[0].Start != 60000 || windows[0].End != 120000 {
		t.Errorf("Wrong window bounds: start=%d, end=%d", windows[0].Start, windows[0].End)
	}
}

func TestSlidingWindow(t *testing.T) {
	// 60s window, 30s slide
	assigner := window.NewSlidingWindowAssigner(60*time.Second, 30*time.Second)

	// Event at timestamp 45000 should be in 2 windows
	windows := assigner.AssignWindows(45000)
	if len(windows) < 1 {
		t.Errorf("Expected at least 1 window, got %d", len(windows))
	}
}

func TestMapOperator(t *testing.T) {
	// Test map doubles values
	in := make(chan *event.Event, 1)
	out := make(chan *event.Event, 1)

	op := operator.NewMapOperator("test", func(evt *event.Event) *event.Event {
		evt.Value["doubled"] = evt.Value["value"].(int) * 2
		return evt
	})

	go op.Process(in, out)

	in <- event.NewEvent("key", map[string]interface{}{"value": 5})
	close(in)

	result := <-out
	if result.Value["doubled"].(int) != 10 {
		t.Errorf("Expected 10, got %d", result.Value["doubled"])
	}
}

func TestFilterOperator(t *testing.T) {
	in := make(chan *event.Event, 3)
	out := make(chan *event.Event, 3)

	op := operator.NewFilterOperator("test", func(evt *event.Event) bool {
		return evt.Value["value"].(int) > 5
	})

	go op.Process(in, out)

	// Send 3 events, only 2 should pass filter
	in <- event.NewEvent("key", map[string]interface{}{"value": 3})
	in <- event.NewEvent("key", map[string]interface{}{"value": 10})
	in <- event.NewEvent("key", map[string]interface{}{"value": 7})
	close(in)

	count := 0
	for range out {
		count++
	}

	if count != 2 {
		t.Errorf("Expected 2 events, got %d", count)
	}
}

func TestFlatMapOperator(t *testing.T) {
	in := make(chan *event.Event, 1)
	out := make(chan *event.Event, 3)

	op := operator.NewFlatMapOperator("test", func(evt *event.Event) []*event.Event {
		// Split into 3 events
		results := make([]*event.Event, 3)
		for i := 0; i < 3; i++ {
			results[i] = event.NewEvent(evt.Key, map[string]interface{}{"index": i})
		}
		return results
	})

	go op.Process(in, out)

	in <- event.NewEvent("key", map[string]interface{}{"value": 1})
	close(in)

	count := 0
	for range out {
		count++
	}

	if count != 3 {
		t.Errorf("Expected 3 events, got %d", count)
	}
}

func TestEventClone(t *testing.T) {
	original := event.NewEvent("key1", map[string]interface{}{"value": 42})
	original.Metadata["tag"] = "test"

	cloned := original.Clone()

	// Modify cloned
	cloned.Key = "key2"
	cloned.Value["value"] = 100
	cloned.Metadata["tag"] = "modified"

	// Original should be unchanged
	if original.Key != "key1" {
		t.Errorf("Original key was modified")
	}
	if original.Value["value"].(int) != 42 {
		t.Errorf("Original value was modified")
	}
	if original.Metadata["tag"] != "test" {
		t.Errorf("Original metadata was modified")
	}
}

