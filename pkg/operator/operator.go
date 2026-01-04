package operator

import "streamflow/pkg/event"

// Operator is the interface all transformations implement
type Operator interface {
	Process(in <-chan *event.Event, out chan<- *event.Event)
	Name() string
}

// MapFunc transforms one event to another
type MapFunc func(*event.Event) *event.Event

// MapOperator applies a function to each event
type MapOperator struct {
	name string
	fn   MapFunc
}

func NewMapOperator(name string, fn MapFunc) *MapOperator {
	return &MapOperator{name: name, fn: fn}
}

func (m *MapOperator) Process(in <-chan *event.Event, out chan<- *event.Event) {
	for evt := range in {
		transformed := m.fn(evt)
		if transformed != nil {
			out <- transformed
		}
	}
	close(out)
}

func (m *MapOperator) Name() string {
	return m.name
}

// FilterFunc returns true if event should be kept
type FilterFunc func(*event.Event) bool

// FilterOperator filters events based on predicate
type FilterOperator struct {
	name string
	fn   FilterFunc
}

func NewFilterOperator(name string, fn FilterFunc) *FilterOperator {
	return &FilterOperator{name: name, fn: fn}
}

func (f *FilterOperator) Process(in <-chan *event.Event, out chan<- *event.Event) {
	for evt := range in {
		if f.fn(evt) {
			out <- evt
		}
	}
	close(out)
}

func (f *FilterOperator) Name() string {
	return f.name
}

// FlatMapFunc transforms one event into multiple events
type FlatMapFunc func(*event.Event) []*event.Event

// FlatMapOperator expands one event into many
type FlatMapOperator struct {
	name string
	fn   FlatMapFunc
}

func NewFlatMapOperator(name string, fn FlatMapFunc) *FlatMapOperator {
	return &FlatMapOperator{name: name, fn: fn}
}

func (fm *FlatMapOperator) Process(in <-chan *event.Event, out chan<- *event.Event) {
	for evt := range in {
		results := fm.fn(evt)
		for _, result := range results {
			out <- result
		}
	}
	close(out)
}

func (fm *FlatMapOperator) Name() string {
	return fm.name
}

