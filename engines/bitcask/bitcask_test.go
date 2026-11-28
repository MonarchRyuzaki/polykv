package bitcask

import (
	"bytes"
	"errors"
	"reflect"
	"testing"

	"github.com/MonarchRyuzaki/bigcat"
	"github.com/MonarchRyuzaki/polykv/engine"
)

func TestBitcaskAdapterContract(t *testing.T) {
	dir := t.TempDir()
	eng, err := engine.Open("bitcask", dir)
	if err != nil {
		t.Fatalf("engine.Open(bitcask) failed: %v", err)
	}
	defer eng.Close()

	if eng.Name() != "bitcask" {
		t.Fatalf("expected name bitcask, got %q", eng.Name())
	}

	if _, err := eng.Get([]byte("missing")); !errors.Is(err, engine.ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}

	if err := eng.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	got, err := eng.Get([]byte("k1"))
	if err != nil || !bytes.Equal(got, []byte("v1")) {
		t.Fatalf("Get mismatch: got=%q err=%v", got, err)
	}

	if err := eng.ApplyBatch([]engine.BatchOp{
		{Key: []byte("b"), Value: []byte("2")},
		{Key: []byte("a"), Value: []byte("1")},
		{Key: []byte("k1"), Delete: true},
	}); err != nil {
		t.Fatalf("ApplyBatch failed: %v", err)
	}

	if _, err := eng.Get([]byte("k1")); !errors.Is(err, engine.ErrKeyNotFound) {
		t.Fatalf("expected k1 deleted, got %v", err)
	}

	kl := eng.(engine.KeyLister)
	keys, err := kl.Keys()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"a", "b"}
	if !reflect.DeepEqual(keys, want) {
		t.Fatalf("expected keys %v, got %v", want, keys)
	}

	comp := eng.(engine.Compactor)
	if err := comp.Compact(); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}

	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen via explicit Open with options
	eng2, err := Open(dir, bigcat.WithSyncOnWrite(false))
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close()

	gotA, err := eng2.Get([]byte("a"))
	if err != nil || !bytes.Equal(gotA, []byte("1")) {
		t.Fatalf("persistence check failed: got=%q err=%v", gotA, err)
	}
}
