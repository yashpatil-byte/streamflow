package checkpoint

import (
	"fmt"
	"streamflow/pkg/state"
	"time"
)

// Coordinator manages periodic checkpoints
type Coordinator struct {
	stores   []state.StateStore
	interval time.Duration
	stopCh   chan struct{}
}

func NewCoordinator(interval time.Duration) *Coordinator {
	return &Coordinator{
		stores:   make([]state.StateStore, 0),
		interval: interval,
		stopCh:   make(chan struct{}),
	}
}

func (c *Coordinator) RegisterStore(store state.StateStore) {
	c.stores = append(c.stores, store)
}

func (c *Coordinator) Start() {
	go func() {
		ticker := time.NewTicker(c.interval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				c.performCheckpoint()
			case <-c.stopCh:
				return
			}
		}
	}()
}

func (c *Coordinator) performCheckpoint() {
	for i, store := range c.stores {
		if err := store.Checkpoint(); err != nil {
			fmt.Printf("Checkpoint error for store %d: %v\n", i, err)
		}
	}
}

func (c *Coordinator) Stop() {
	close(c.stopCh)
}

