package ryudb

import (
	"bytes"
	"errors"
	"reflect"
	"testing"

	"github.com/MonarchRyuzaki/polykv/engine"
)

func TestRyuDBAdapterContractAndTransactions(t *testing.T) {
	dir := t.TempDir()
	eng, err := engine.Open("ryudb", dir)
	if err != nil {
		t.Fatalf("engine.Open(ryudb) failed: %v", err)
	}
	defer eng.Close()

	if eng.Name() != "ryudb" {
		t.Fatalf("expected name ryudb, got %q", eng.Name())
	}

	if _, err := eng.Get([]byte("missing")); !errors.Is(err, engine.ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}

	if err := eng.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}

	if err := eng.ApplyBatch([]engine.BatchOp{
		{Key: []byte("b"), Value: []byte("2")},
		{Key: []byte("a"), Value: []byte("1")},
		{Key: []byte("k1"), Delete: true},
	}); err != nil {
		t.Fatalf("ApplyBatch failed: %v", err)
	}

	kl := eng.(engine.KeyLister)
	keys, err := kl.Keys()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(keys, []string{"a", "b"}) {
		t.Fatalf("expected [a b], got %v", keys)
	}

	// Interactive transaction commit & rollback & conflict
	txEng := eng.(engine.Transactional)
	tx1, err := txEng.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx1.Rollback() }()

	if err := tx1.Put([]byte("txk"), []byte("v1")); err != nil {
		t.Fatal(err)
	}

	tx2, err := txEng.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx2.Rollback() }()

	if err := tx2.Put([]byte("txk"), []byte("v2")); !errors.Is(err, engine.ErrWriteConflict) {
		t.Fatalf("expected ErrWriteConflict, got %v", err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatal(err)
	}

	got, err := eng.Get([]byte("txk"))
	if err != nil || !bytes.Equal(got, []byte("v1")) {
		t.Fatalf("expected txk=v1, got %q err=%v", got, err)
	}

	comp := eng.(engine.Compactor)
	if err := comp.Compact(); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
}
