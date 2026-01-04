package source

import (
	"bufio"
	"encoding/json"
	"os"
	"streamflow/pkg/event"
	"time"
)

// Source produces events into the pipeline
type Source interface {
	Start(out chan<- *event.Event) error
	Stop() error
}

// FileSource reads events from a file (one JSON per line)
type FileSource struct {
	filepath string
	running  bool
}

func NewFileSource(filepath string) *FileSource {
	return &FileSource{filepath: filepath}
}

func (f *FileSource) Start(out chan<- *event.Event) error {
	f.running = true

	file, err := os.Open(f.filepath)
	if err != nil {
		return err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() && f.running {
		var data map[string]interface{}
		if err := json.Unmarshal(scanner.Bytes(), &data); err != nil {
			continue
		}

		evt := event.NewEvent("", data)
		out <- evt
	}

	close(out)
	return scanner.Err()
}

func (f *FileSource) Stop() error {
	f.running = false
	return nil
}

// GeneratorSource generates synthetic events (for testing)
type GeneratorSource struct {
	rate     int           // events per second
	duration time.Duration
	running  bool
}

func NewGeneratorSource(rate int, duration time.Duration) *GeneratorSource {
	return &GeneratorSource{rate: rate, duration: duration}
}

func (g *GeneratorSource) Start(out chan<- *event.Event) error {
	g.running = true

	ticker := time.NewTicker(time.Second / time.Duration(g.rate))
	defer ticker.Stop()

	timeout := time.After(g.duration)

	i := 0
	for g.running {
		select {
		case <-ticker.C:
			evt := event.NewEvent(
				"key",
				map[string]interface{}{
					"id":    i,
					"value": i * 10,
				},
			)
			out <- evt
			i++
		case <-timeout:
			g.running = false
		}
	}

	close(out)
	return nil
}

func (g *GeneratorSource) Stop() error {
	g.running = false
	return nil
}

