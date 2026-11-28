// Package bitcask adapts github.com/MonarchRyuzaki/bigcat to PolyKV's pluggable Engine contract.
package bitcask

import (
	"errors"
	"fmt"
	"sort"

	"github.com/MonarchRyuzaki/bigcat"
	"github.com/MonarchRyuzaki/polykv/engine"
)

func init() {
	engine.Register("bitcask", func(dir string) (engine.Engine, error) {
		return Open(dir)
	})
}

// Adapter wraps a *bigcat.DB instance behind engine.Engine, KeyLister, and Compactor.
type Adapter struct {
	db *bigcat.DB
}

// Open opens a BigCat Bitcask database inside dir with the provided options.
func Open(dir string, opts ...bigcat.Option) (*Adapter, error) {
	db, err := bigcat.Open(dir, opts...)
	if err != nil {
		return nil, err
	}
	return &Adapter{db: db}, nil
}

// Name returns "bitcask".
func (a *Adapter) Name() string {
	return "bitcask"
}

// Put appends a key-value pair through BigCat's GroupCommitter.
func (a *Adapter) Put(key, value []byte) error {
	return mapError(a.db.Put(key, value))
}

// Get retrieves key via BigCat's KeyDir + 1-seek pread pathway.
func (a *Adapter) Get(key []byte) ([]byte, error) {
	val, err := a.db.Get(key)
	if err != nil {
		return nil, mapError(err)
	}
	return val, nil
}

// Delete appends a tombstone and evicts key from KeyDir.
func (a *Adapter) Delete(key []byte) error {
	return mapError(a.db.Delete(key))
}

// ApplyBatch commits all Put/Delete operations atomically via BigCat's WriteBatch.
func (a *Adapter) ApplyBatch(ops []engine.BatchOp) error {
	if len(ops) == 0 {
		return nil
	}

	batch := bigcat.NewWriteBatch()
	for _, op := range ops {
		if op.Delete {
			if err := batch.Delete(op.Key); err != nil {
				return mapError(err)
			}
		} else {
			if err := batch.Put(op.Key, op.Value); err != nil {
				return mapError(err)
			}
		}
	}
	return mapError(a.db.WriteBatch(batch))
}

// Keys lists all live keys currently indexed in KeyDir in sorted order.
func (a *Adapter) Keys() ([]string, error) {
	keys := a.db.Keys()
	sort.Strings(keys)
	return keys, nil
}

// Compact triggers Bitcask's 4-phase crash-safe Merge() + .hint generation.
func (a *Adapter) Compact() error {
	return mapError(a.db.Merge())
}

// Close flushes pending writes, stops background compaction, and closes files.
func (a *Adapter) Close() error {
	return mapError(a.db.Close())
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, bigcat.ErrKeyNotFound):
		return fmt.Errorf("%w: %v", engine.ErrKeyNotFound, err)
	case errors.Is(err, bigcat.ErrDatabaseClosed):
		return fmt.Errorf("%w: %v", engine.ErrDatabaseClosed, err)
	case errors.Is(err, bigcat.ErrEmptyKey):
		return fmt.Errorf("%w: %v", engine.ErrEmptyKey, err)
	default:
		return err
	}
}
