package window

import "time"

// WindowType defines the windowing strategy
type WindowType int

const (
	Tumbling WindowType = iota // Fixed, non-overlapping
	Sliding                     // Fixed size, overlapping
	Session                     // Gap-based, variable size
)

// WindowSpec specifies windowing parameters
type WindowSpec struct {
	Type    WindowType
	Size    time.Duration // Window size
	Slide   time.Duration // Slide interval (for sliding windows)
	GapTime time.Duration // Inactivity gap (for session windows)
}

// NewTumblingWindow creates fixed windows
func NewTumblingWindow(size time.Duration) *WindowSpec {
	return &WindowSpec{
		Type: Tumbling,
		Size: size,
	}
}

// NewSlidingWindow creates overlapping windows
func NewSlidingWindow(size, slide time.Duration) *WindowSpec {
	return &WindowSpec{
		Type:  Sliding,
		Size:  size,
		Slide: slide,
	}
}

// NewSessionWindow creates gap-based windows
func NewSessionWindow(gap time.Duration) *WindowSpec {
	return &WindowSpec{
		Type:    Session,
		GapTime: gap,
	}
}

// Window represents a time window with start and end
type Window struct {
	Start int64 // Start time (Unix ms)
	End   int64 // End time (Unix ms)
}

// Contains checks if timestamp falls in window
func (w *Window) Contains(timestamp int64) bool {
	return timestamp >= w.Start && timestamp < w.End
}

// WindowAssigner assigns events to windows
type WindowAssigner interface {
	AssignWindows(eventTime int64) []*Window
}

// TumblingWindowAssigner assigns to single non-overlapping window
type TumblingWindowAssigner struct {
	size time.Duration
}

func NewTumblingWindowAssigner(size time.Duration) *TumblingWindowAssigner {
	return &TumblingWindowAssigner{size: size}
}

func (t *TumblingWindowAssigner) AssignWindows(eventTime int64) []*Window {
	sizeMs := t.size.Milliseconds()
	start := (eventTime / sizeMs) * sizeMs
	end := start + sizeMs

	return []*Window{{Start: start, End: end}}
}

// SlidingWindowAssigner assigns to multiple overlapping windows
type SlidingWindowAssigner struct {
	size  time.Duration
	slide time.Duration
}

func NewSlidingWindowAssigner(size, slide time.Duration) *SlidingWindowAssigner {
	return &SlidingWindowAssigner{size: size, slide: slide}
}

func (s *SlidingWindowAssigner) AssignWindows(eventTime int64) []*Window {
	sizeMs := s.size.Milliseconds()
	slideMs := s.slide.Milliseconds()

	// Calculate which windows this event belongs to
	firstWindowStart := (eventTime / slideMs) * slideMs

	windows := make([]*Window, 0)

	// Generate all windows that contain this event
	for windowStart := firstWindowStart; windowStart > eventTime-sizeMs; windowStart -= slideMs {
		if windowStart <= eventTime {
			windows = append(windows, &Window{
				Start: windowStart,
				End:   windowStart + sizeMs,
			})
		}
	}

	return windows
}

// SessionWindowAssigner assigns to gap-based windows
type SessionWindowAssigner struct {
	gapTime time.Duration
}

func NewSessionWindowAssigner(gapTime time.Duration) *SessionWindowAssigner {
	return &SessionWindowAssigner{gapTime: gapTime}
}

func (s *SessionWindowAssigner) AssignWindows(eventTime int64) []*Window {
	// Session windows are created dynamically based on gaps
	// For simplicity, each event starts its own window initially
	// Windows are merged later when processing
	return []*Window{{
		Start: eventTime,
		End:   eventTime + s.gapTime.Milliseconds(),
	}}
}

