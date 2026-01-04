package sink

import (
	"bytes"
	"encoding/json"
	"net/http"
	"streamflow/pkg/event"
)

// MiniKVSink writes to MiniKV cluster
type MiniKVSink struct {
	gatewayURL string
	client     *http.Client
}

func NewMiniKVSink(gatewayURL string) *MiniKVSink {
	return &MiniKVSink{
		gatewayURL: gatewayURL,
		client:     &http.Client{},
	}
}

func (m *MiniKVSink) Write(evt *event.Event) error {
	// Write to MiniKV: /set/{key}
	url := m.gatewayURL + "/set/" + evt.Key

	jsonData, err := json.Marshal(evt.Value)
	if err != nil {
		return err
	}

	_, err = m.client.Post(url, "application/json", bytes.NewBuffer(jsonData))
	return err
}

func (m *MiniKVSink) Close() error {
	return nil
}

