package operator

import (
	"streamflow/pkg/event"
	"streamflow/pkg/state"
)

// ReduceOperator maintains running state
type ReduceOperator struct {
	name    string
	fn      func(acc, curr interface{}) interface{}
	initial interface{}
	state   state.StateStore
}

func NewReduceOperator(name string, fn func(acc, curr interface{}) interface{}, initial interface{}, store state.StateStore) *ReduceOperator {
	return &ReduceOperator{
		name:    name,
		fn:      fn,
		initial: initial,
		state:   store,
	}
}

func (r *ReduceOperator) Process(in <-chan *event.Event, out chan<- *event.Event) {
	// Restore state from checkpoint
	acc, err := r.state.Get("accumulator")
	if err != nil || acc == nil {
		acc = r.initial
	}

	for evt := range in {
		// Update accumulator
		acc = r.fn(acc, evt.Value)

		// Save state
		r.state.Put("accumulator", acc)

		// Emit updated result
		result := evt.Clone()
		result.Value["accumulator"] = acc
		out <- result
	}

	// Final checkpoint
	r.state.Checkpoint()
	close(out)
}

func (r *ReduceOperator) Name() string {
	return r.name
}

// DeduplicateOperator removes duplicate events based on key
type DeduplicateOperator struct {
	name  string
	state state.StateStore
}

func NewDeduplicateOperator(name string, store state.StateStore) *DeduplicateOperator {
	return &DeduplicateOperator{
		name:  name,
		state: store,
	}
}

func (d *DeduplicateOperator) Process(in <-chan *event.Event, out chan<- *event.Event) {
	for evt := range in {
		// Check if we've seen this key before
		seen, _ := d.state.Get(evt.Key)
		if seen == nil {
			// First time seeing this key
			d.state.Put(evt.Key, true)
			out <- evt
		}
		// Otherwise, skip (duplicate)
	}

	d.state.Checkpoint()
	close(out)
}

func (d *DeduplicateOperator) Name() string {
	return d.name
}

