package sink

import (
	"encoding/json"
	"fmt"
	"os"
	"streamflow/pkg/event"
)

// Sink consumes events from the pipeline
type Sink interface {
	Write(evt *event.Event) error
	Close() error
}

// StdoutSink prints events to stdout
type StdoutSink struct{}

func NewStdoutSink() *StdoutSink {
	return &StdoutSink{}
}

func (s *StdoutSink) Write(evt *event.Event) error {
	json, _ := json.Marshal(evt)
	fmt.Println(string(json))
	return nil
}

func (s *StdoutSink) Close() error {
	return nil
}

// FileSink writes events to a file
type FileSink struct {
	filepath string
	file     *os.File
}

func NewFileSink(filepath string) *FileSink {
	return &FileSink{filepath: filepath}
}

func (f *FileSink) Write(evt *event.Event) error {
	if f.file == nil {
		file, err := os.OpenFile(f.filepath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			return err
		}
		f.file = file
	}

	json, _ := json.Marshal(evt)
	_, err := f.file.WriteString(string(json) + "\n")
	return err
}

func (f *FileSink) Close() error {
	if f.file != nil {
		return f.file.Close()
	}
	return nil
}

