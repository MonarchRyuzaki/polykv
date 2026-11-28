// Package ryudb adapts github.com/MonarchRyuzaki/ryu-db to PolyKV's pluggable Engine
// and Transactional contracts.
package ryudb

import (
	"errors"
	"fmt"

	"github.com/MonarchRyuzaki/polykv/engine"
	ryu "github.com/MonarchRyuzaki/ryu-db/pkg/ryudb"
)

func init() {
	engine.Register("ryudb", func(dir string) (engine.Engine, error) {
		return Open(dir)
	})
}

// Adapter wraps a *ryudb.DB instance behind engine.Engine, KeyLister, Compactor, and Transactional.
type Adapter struct {
	db *ryu.DB
}

// Open opens or recovers a RyuDB instance inside dir with the provided options.
func Open(dir string, opts ...ryu.Option) (*Adapter, error) {
	db, err := ryu.Open(dir, opts...)
	if err != nil {
		return nil, err
	}
	return &Adapter{db: db}, nil
}

// Name returns "ryudb".
func (a *Adapter) Name() string {
	return "ryudb"
}

// Put writes a key-value pair inside an auto-committed MVCC transaction.
func (a *Adapter) Put(key, value []byte) error {
	return mapError(a.db.Put(key, value))
}

// Get fetches the latest committed value visible for key.
func (a *Adapter) Get(key []byte) ([]byte, error) {
	val, err := a.db.Get(key)
	if err != nil {
		return nil, mapError(err)
	}
	return val, nil
}

// Delete removes key, returning engine.ErrKeyNotFound if it does not exist.
func (a *Adapter) Delete(key []byte) error {
	return mapError(a.db.Delete(key))
}

// ApplyBatch commits all Put/Delete operations inside a single ACID MVCC transaction.
func (a *Adapter) ApplyBatch(ops []engine.BatchOp) error {
	if len(ops) == 0 {
		return nil
	}

	tx, err := a.db.Begin()
	if err != nil {
		return mapError(err)
	}
	defer func() { _ = tx.Rollback() }()

	for _, op := range ops {
		if op.Delete {
			err = tx.Delete(op.Key)
			if errors.Is(err, ryu.ErrKeyNotFound) {
				err = nil
			}
		} else {
			err = tx.Put(op.Key, op.Value)
		}
		if err != nil {
			return mapError(err)
		}
	}
	return mapError(tx.Commit())
}

// Keys returns all live committed user keys in lexicographical order.
func (a *Adapter) Keys() ([]string, error) {
	keys, err := a.db.Keys()
	if err != nil {
		return nil, mapError(err)
	}
	return keys, nil
}

// Compact triggers RyuDB MVCC Vacuum + ARIES fuzzy WAL Checkpoint.
func (a *Adapter) Compact() error {
	return mapError(a.db.Compact())
}

// Begin opens an interactive ACID MVCC transaction.
func (a *Adapter) Begin() (engine.Tx, error) {
	tx, err := a.db.Begin()
	if err != nil {
		return nil, mapError(err)
	}
	return &txAdapter{tx: tx}, nil
}

// Close shuts down background vacuum/checkpoint routines and flushes dirty pages.
func (a *Adapter) Close() error {
	return mapError(a.db.Close())
}

type txAdapter struct {
	tx *ryu.Tx
}

func (t *txAdapter) Put(key, value []byte) error {
	return mapError(t.tx.Put(key, value))
}

func (t *txAdapter) Get(key []byte) ([]byte, error) {
	val, err := t.tx.Get(key)
	if err != nil {
		return nil, mapError(err)
	}
	return val, nil
}

func (t *txAdapter) Delete(key []byte) error {
	return mapError(t.tx.Delete(key))
}

func (t *txAdapter) Commit() error {
	return mapError(t.tx.Commit())
}

func (t *txAdapter) Rollback() error {
	return mapError(t.tx.Rollback())
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, ryu.ErrKeyNotFound):
		return fmt.Errorf("%w: %v", engine.ErrKeyNotFound, err)
	case errors.Is(err, ryu.ErrWriteConflict):
		return fmt.Errorf("%w: %v", engine.ErrWriteConflict, err)
	case errors.Is(err, ryu.ErrDatabaseClosed):
		return fmt.Errorf("%w: %v", engine.ErrDatabaseClosed, err)
	case errors.Is(err, ryu.ErrTransactionClosed):
		return fmt.Errorf("%w: %v", engine.ErrTransactionClosed, err)
	case errors.Is(err, ryu.ErrEmptyKey):
		return fmt.Errorf("%w: %v", engine.ErrEmptyKey, err)
	default:
		return err
	}
}
