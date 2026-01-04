package state

import (
	"encoding/json"

	bolt "go.etcd.io/bbolt"
)

// StateStore provides fault-tolerant state storage
type StateStore interface {
	Get(key string) (interface{}, error)
	Put(key string, value interface{}) error
	Delete(key string) error
	Checkpoint() error
	Restore() error
}

// BoltDBStore uses BoltDB for persistence
type BoltDBStore struct {
	db         *bolt.DB
	bucketName string
}

func NewBoltDBStore(filepath string) (*BoltDBStore, error) {
	db, err := bolt.Open(filepath, 0600, nil)
	if err != nil {
		return nil, err
	}

	store := &BoltDBStore{
		db:         db,
		bucketName: "streamflow_state",
	}

	// Create bucket
	err = db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte(store.bucketName))
		return err
	})

	return store, err
}

func (b *BoltDBStore) Get(key string) (interface{}, error) {
	var value interface{}

	err := b.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte(b.bucketName))
		data := bucket.Get([]byte(key))
		if data == nil {
			return nil
		}
		return json.Unmarshal(data, &value)
	})

	return value, err
}

func (b *BoltDBStore) Put(key string, value interface{}) error {
	return b.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte(b.bucketName))
		data, err := json.Marshal(value)
		if err != nil {
			return err
		}
		return bucket.Put([]byte(key), data)
	})
}

func (b *BoltDBStore) Delete(key string) error {
	return b.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte(b.bucketName))
		return bucket.Delete([]byte(key))
	})
}

func (b *BoltDBStore) Checkpoint() error {
	return b.db.Sync()
}

func (b *BoltDBStore) Restore() error {
	// State is automatically restored when opening BoltDB
	return nil
}

func (b *BoltDBStore) Close() error {
	return b.db.Close()
}

// MemoryStore is an in-memory state store (for testing)
type MemoryStore struct {
	data map[string]interface{}
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		data: make(map[string]interface{}),
	}
}

func (m *MemoryStore) Get(key string) (interface{}, error) {
	return m.data[key], nil
}

func (m *MemoryStore) Put(key string, value interface{}) error {
	m.data[key] = value
	return nil
}

func (m *MemoryStore) Delete(key string) error {
	delete(m.data, key)
	return nil
}

func (m *MemoryStore) Checkpoint() error {
	return nil
}

func (m *MemoryStore) Restore() error {
	return nil
}

