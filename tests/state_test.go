package tests

import (
	"os"
	"streamflow/pkg/state"
	"testing"
)

func TestMemoryStore(t *testing.T) {
	store := state.NewMemoryStore()

	// Test Put and Get
	err := store.Put("key1", "value1")
	if err != nil {
		t.Errorf("Put failed: %v", err)
	}

	val, err := store.Get("key1")
	if err != nil {
		t.Errorf("Get failed: %v", err)
	}
	if val != "value1" {
		t.Errorf("Expected 'value1', got %v", val)
	}

	// Test Delete
	err = store.Delete("key1")
	if err != nil {
		t.Errorf("Delete failed: %v", err)
	}

	val, err = store.Get("key1")
	if val != nil {
		t.Errorf("Expected nil after delete, got %v", val)
	}
}

func TestBoltDBStore(t *testing.T) {
	// Create temporary file
	tmpfile := "/tmp/streamflow_test.db"
	defer os.Remove(tmpfile)

	store, err := state.NewBoltDBStore(tmpfile)
	if err != nil {
		t.Fatalf("Failed to create BoltDB store: %v", err)
	}
	defer store.Close()

	// Test Put and Get
	err = store.Put("key1", map[string]interface{}{"value": 42})
	if err != nil {
		t.Errorf("Put failed: %v", err)
	}

	val, err := store.Get("key1")
	if err != nil {
		t.Errorf("Get failed: %v", err)
	}
	if val == nil {
		t.Errorf("Expected value, got nil")
	}

	// Test Checkpoint
	err = store.Checkpoint()
	if err != nil {
		t.Errorf("Checkpoint failed: %v", err)
	}
}

