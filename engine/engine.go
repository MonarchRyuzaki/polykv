// Package engine defines the pluggable storage engine contract and capability interfaces
// used by PolyKV's RESP server and benchmark suite.
//
// Each concrete backend owns its persistence format, concurrency control, crash recovery,
// and space-reclamation / garbage collection lifecycle behind this boundary.
package engine

import (
	"errors"
	"fmt"
	"sort"
	"sync"
)

var (
	// ErrKeyNotFound is returned when a requested key does not exist or has been deleted.
	ErrKeyNotFound = errors.New("key not found")

	// ErrWriteConflict is returned when an MVCC transaction aborts due to a concurrent conflict.
	ErrWriteConflict = errors.New("write-write conflict")

	// ErrDatabaseClosed is returned when operations target a closed engine instance.
	ErrDatabaseClosed = errors.New("database is closed")

	// ErrTransactionClosed is returned when operating on a committed or rolled-back transaction.
	ErrTransactionClosed = errors.New("transaction is already closed")

	// ErrEmptyKey is returned when an empty key slice is supplied.
	ErrEmptyKey = errors.New("key cannot be empty")

	// ErrUnsupported is returned when an operation requires an optional engine capability.
	ErrUnsupported = errors.New("operation not supported by active engine")
)

// BatchOp represents a single mutation inside an atomic batch commit.
type BatchOp struct {
	Key    []byte
	Value  []byte
	Delete bool
}

// Engine defines the core key-value operations required from any PolyKV backend.
type Engine interface {
	// Name returns the lowercase identifier of the storage engine (e.g. "bitcask", "ryudb").
	Name() string

	// Put stores or overwrites a key-value pair durably according to engine configuration.
	Put(key, value []byte) error

	// Get fetches the value associated with key, or returns ErrKeyNotFound.
	Get(key []byte) ([]byte, error)

	// Delete removes key, returning ErrKeyNotFound if the key did not exist.
	Delete(key []byte) error

	// ApplyBatch commits a slice of Put/Delete mutations as a single atomic unit.
	ApplyBatch(ops []BatchOp) error

	// Close flushes pending state and shuts down background workers and file handles.
	Close() error
}

// KeyLister is an optional capability for backends that support enumerating active keys.
type KeyLister interface {
	Keys() ([]string, error)
}

// Compactor is an optional capability for backends with explicit space reclamation
// (e.g., Bitcask compaction/merging or MVCC Vacuum + WAL Checkpoint).
type Compactor interface {
	Compact() error
}

// Transactional is an optional capability for ACID multi-statement transaction engines.
type Transactional interface {
	Begin() (Tx, error)
}

// Tx represents an interactive transaction handle created by Transactional.Begin.
type Tx interface {
	Put(key, value []byte) error
	Get(key []byte) ([]byte, error)
	Delete(key []byte) error
	Commit() error
	Rollback() error
}

// Factory constructs an Engine instance rooted at dir using backend defaults.
type Factory func(dir string) (Engine, error)

var (
	registryMu sync.RWMutex
	factories  = make(map[string]Factory)
)

// Register associates an engine name (such as "bitcask" or "ryudb") with a constructor.
func Register(name string, factory Factory) {
	registryMu.Lock()
	defer registryMu.Unlock()
	factories[name] = factory
}

// Open instantiates a registered engine by name inside dir.
func Open(name, dir string) (Engine, error) {
	registryMu.RLock()
	factory, ok := factories[name]
	registryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown storage engine %q (available: %v)", name, Registered())
	}
	return factory(dir)
}

// Registered returns the sorted list of registered backend names.
func Registered() []string {
	registryMu.RLock()
	defer registryMu.RUnlock()
	names := make([]string, 0, len(factories))
	for name := range factories {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
