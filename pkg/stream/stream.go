package stream

import (
	"streamflow/pkg/event"
	"streamflow/pkg/operator"
	"streamflow/pkg/sink"
	"streamflow/pkg/source"
	"streamflow/pkg/window"
)

// Stream represents a data processing pipeline
type Stream struct {
	source    source.Source
	operators []operator.Operator
	sink      sink.Sink
}

// NewStream creates a new stream from a source
func NewStream(src source.Source) *Stream {
	return &Stream{
		source:    src,
		operators: make([]operator.Operator, 0),
	}
}

// Map applies a transformation to each event
func (s *Stream) Map(fn operator.MapFunc) *Stream {
	s.operators = append(s.operators, operator.NewMapOperator("map", fn))
	return s
}

// Filter keeps only events matching predicate
func (s *Stream) Filter(fn operator.FilterFunc) *Stream {
	s.operators = append(s.operators, operator.NewFilterOperator("filter", fn))
	return s
}

// FlatMap expands one event into many
func (s *Stream) FlatMap(fn operator.FlatMapFunc) *Stream {
	s.operators = append(s.operators, operator.NewFlatMapOperator("flatmap", fn))
	return s
}

// Sink sets the output destination
func (s *Stream) Sink(snk sink.Sink) *Stream {
	s.sink = snk
	return s
}

// Window creates a windowed stream
func (s *Stream) Window(spec *window.WindowSpec) *WindowedStream {
	var assigner window.WindowAssigner

	switch spec.Type {
	case window.Tumbling:
		assigner = window.NewTumblingWindowAssigner(spec.Size)
	case window.Sliding:
		assigner = window.NewSlidingWindowAssigner(spec.Size, spec.Slide)
	case window.Session:
		assigner = window.NewSessionWindowAssigner(spec.GapTime)
	}

	return &WindowedStream{
		stream:   s,
		assigner: assigner,
		spec:     spec,
	}
}

// Run executes the pipeline
func (s *Stream) Run() error {
	// Create channels connecting operators
	channels := make([]chan *event.Event, len(s.operators)+1)
	for i := range channels {
		channels[i] = make(chan *event.Event, 100) // Buffered
	}

	// Start source
	go s.source.Start(channels[0])

	// Start operators (chain them together)
	for i, op := range s.operators {
		go op.Process(channels[i], channels[i+1])
	}

	// Consume from last channel and write to sink
	lastChannel := channels[len(channels)-1]
	for evt := range lastChannel {
		if err := s.sink.Write(evt); err != nil {
			return err
		}
	}

	return s.sink.Close()
}

// WindowedStream represents a stream with windowing
type WindowedStream struct {
	stream   *Stream
	assigner window.WindowAssigner
	spec     *window.WindowSpec
}

