package event

import "time"

// Event represents a single data record in the stream
type Event struct {
	Key       string                 // Partition key
	Value     map[string]interface{} // Event payload
	Timestamp int64                  // Event time (Unix milliseconds)
	Metadata  map[string]string      // Optional metadata
}

// NewEvent creates a new event with current timestamp
func NewEvent(key string, value map[string]interface{}) *Event {
	return &Event{
		Key:       key,
		Value:     value,
		Timestamp: time.Now().UnixMilli(),
		Metadata:  make(map[string]string),
	}
}

// WithTimestamp sets a custom timestamp
func (e *Event) WithTimestamp(ts int64) *Event {
	e.Timestamp = ts
	return e
}

// Clone creates a deep copy
func (e *Event) Clone() *Event {
	cloned := &Event{
		Key:       e.Key,
		Timestamp: e.Timestamp,
		Value:     make(map[string]interface{}),
		Metadata:  make(map[string]string),
	}

	for k, v := range e.Value {
		cloned.Value[k] = v
	}
	for k, v := range e.Metadata {
		cloned.Metadata[k] = v
	}

	return cloned
}

