package bench

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/MonarchRyuzaki/polykv/engine"
	_ "github.com/MonarchRyuzaki/polykv/engines/bitcask"
	_ "github.com/MonarchRyuzaki/polykv/engines/ryudb"
)

var shootoutEngines = []string{"bitcask", "ryudb"}

func BenchmarkShootout_Put(b *testing.B) {
	val := []byte("benchmark_value_payload_64bytes_0123456789abcdef0123456789abcdef")

	for _, name := range shootoutEngines {
		b.Run(name, func(b *testing.B) {
			eng, err := engine.Open(name, b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			defer eng.Close()

			keys := make([][]byte, 256)
			for i := range keys {
				keys[i] = []byte(fmt.Sprintf("key:%04d", i))
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := eng.Put(keys[i&255], val); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
		})
	}
}

func BenchmarkShootout_ParallelPut(b *testing.B) {
	val := []byte("benchmark_value_payload_64bytes_0123456789abcdef0123456789abcdef")

	for _, name := range shootoutEngines {
		b.Run(name, func(b *testing.B) {
			eng, err := engine.Open(name, b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			defer eng.Close()

			var workerCounter atomic.Uint64

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				wid := workerCounter.Add(1)
				i := 0
				for pb.Next() {
					k := []byte(fmt.Sprintf("pkey:%d:%04d", wid, i&1023))
					if err := eng.Put(k, val); err != nil {
						b.Error(err)
						return
					}
					i++
				}
			})
			b.StopTimer()
		})
	}
}

func BenchmarkShootout_Get(b *testing.B) {
	val := []byte("benchmark_value_payload_64bytes_0123456789abcdef0123456789abcdef")

	for _, name := range shootoutEngines {
		b.Run(name, func(b *testing.B) {
			eng, err := engine.Open(name, b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			defer eng.Close()

			keys := make([][]byte, 1000)
			ops := make([]engine.BatchOp, 1000)
			for i := range keys {
				keys[i] = []byte(fmt.Sprintf("get:%04d", i))
				ops[i] = engine.BatchOp{Key: keys[i], Value: val}
			}
			if err := eng.ApplyBatch(ops); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := eng.Get(keys[i%1000]); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
		})
	}
}

func BenchmarkShootout_Batch10(b *testing.B) {
	val := []byte("benchmark_value_payload_64bytes_0123456789abcdef0123456789abcdef")

	for _, name := range shootoutEngines {
		b.Run(name, func(b *testing.B) {
			eng, err := engine.Open(name, b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			defer eng.Close()

			ops := make([]engine.BatchOp, 10)
			for i := range ops {
				ops[i] = engine.BatchOp{Key: []byte(fmt.Sprintf("bkey:%02d", i)), Value: val}
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := eng.ApplyBatch(ops); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
		})
	}
}

func BenchmarkShootout_ColdStartup_1000Keys(b *testing.B) {
	val := []byte("benchmark_value_payload_256bytes_" + string(make([]byte, 224)))

	for _, name := range shootoutEngines {
		b.Run(name, func(b *testing.B) {
			dir := b.TempDir()
			eng, err := engine.Open(name, dir)
			if err != nil {
				b.Fatal(err)
			}

			ops := make([]engine.BatchOp, 1000)
			for i := range ops {
				ops[i] = engine.BatchOp{Key: []byte(fmt.Sprintf("cold:%04d", i)), Value: val}
			}
			if err := eng.ApplyBatch(ops); err != nil {
				b.Fatal(err)
			}
			if err := eng.(engine.Compactor).Compact(); err != nil {
				b.Fatal(err)
			}
			if err := eng.Close(); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				e, err := engine.Open(name, dir)
				if err != nil {
					b.Fatal(err)
				}
				if err := e.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
