package operator

import (
	"streamflow/pkg/event"
	"streamflow/pkg/window"
	"sync"
	"time"
)

// WindowedStream groups events by windows
type WindowedStream struct {
	assigner window.WindowAssigner
	windows  map[int64][]*event.Event // key: window_start_time
	mu       sync.RWMutex
	windowSize time.Duration
}

func NewWindowedStream(assigner window.WindowAssigner, windowSize time.Duration) *WindowedStream {
	return &WindowedStream{
		assigner:   assigner,
		windows:    make(map[int64][]*event.Event),
		windowSize: windowSize,
	}
}

// AddEvent assigns event to window(s)
func (w *WindowedStream) AddEvent(evt *event.Event) {
	windows := w.assigner.AssignWindows(evt.Timestamp)

	w.mu.Lock()
	defer w.mu.Unlock()

	for _, win := range windows {
		w.windows[win.Start] = append(w.windows[win.Start], evt)
	}
}

// AggregateFunc combines events in a window
type AggregateFunc func([]*event.Event) *event.Event

// Count aggregator
func Count() AggregateFunc {
	return func(events []*event.Event) *event.Event {
		return event.NewEvent(
			"count",
			map[string]interface{}{
				"count": len(events),
			},
		)
	}
}

// Sum aggregator
func Sum(field string) AggregateFunc {
	return func(events []*event.Event) *event.Event {
		sum := 0
		for _, evt := range events {
			if val, ok := evt.Value[field].(int); ok {
				sum += val
			}
		}
		return event.NewEvent(
			"sum",
			map[string]interface{}{
				"sum": sum,
			},
		)
	}
}

// Average aggregator
func Average(field string) AggregateFunc {
	return func(events []*event.Event) *event.Event {
		sum := 0.0
		count := 0
		for _, evt := range events {
			if val, ok := evt.Value[field].(float64); ok {
				sum += val
				count++
			} else if val, ok := evt.Value[field].(int); ok {
				sum += float64(val)
				count++
			}
		}
		avg := 0.0
		if count > 0 {
			avg = sum / float64(count)
		}
		return event.NewEvent(
			"average",
			map[string]interface{}{
				"average": avg,
				"count":   count,
			},
		)
	}
}

// Aggregate applies function to each completed window
func (w *WindowedStream) Aggregate(fn AggregateFunc, out chan<- *event.Event) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		now := time.Now().UnixMilli()

		w.mu.Lock()

		// Find windows that have ended
		for windowStart, events := range w.windows {
			windowEnd := windowStart + w.windowSize.Milliseconds()
			// If window ended more than 1 second ago, process it
			if now > windowEnd+1000 {
				if len(events) > 0 {
					result := fn(events)
					result.Value["window_start"] = windowStart
					result.Value["window_end"] = windowEnd
					out <- result
				}

				delete(w.windows, windowStart)
			}
		}

		w.mu.Unlock()
	}
}

