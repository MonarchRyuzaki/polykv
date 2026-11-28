# PolyKV Benchmarks: Bitcask (`bigcat`) vs. B-Tree (`ryu-db`)

This document records the complete embedded Go (`bench/shootout_test.go`) and live loopback TCP (`redis-benchmark`) comparison between PolyKV's two storage backends under identical workloads, along with a systems-level breakdown of *why* each latency, throughput, and allocation number looks the way it does.

---

## 1. Environment & Methodology

* **Hardware:** AMD Ryzen 5 5600H (12 threads), Linux `amd64` (NVMe SSD)
* **Go Version:** `go1.27.4`
* **Backends Tested:**
  * `bitcask`: `github.com/MonarchRyuzaki/bigcat` (append-only log, `KeyDir` in RAM, adaptive `GroupCommitter`, `.hint` startup, default `SyncOnWrite: true` unless `-sync=false` is passed)
  * `ryudb`: `github.com/MonarchRyuzaki/ryu-db/pkg/ryudb` (4KB Buffer Pool B-Tree, MVCC Snapshot Isolation, First-Updater-Wins, ARIES WAL `fsync(2)` per append)

### Reproduction Commands
```bash
# 1. Embedded Go shootout across both engines
go test -bench=BenchmarkShootout -benchmem -benchtime=500ms -run=^$ ./bench

# 2. Live TCP benchmarks (example for Bitcask)
go build -o bin/polykv ./cmd/polykv
./bin/polykv -engine=bitcask -sync=true -port=6380 -dir=/tmp/polykv-bitcask
redis-benchmark -p 6380 -t set,get,mset -n 2000 -c 20 -r 10000 -q

# 3. Live TCP benchmarks (RyuDB)
./bin/polykv -engine=ryudb -port=6381 -dir=/tmp/polykv-ryudb -checkpoint-interval=0 -vacuum-interval=0
redis-benchmark -p 6381 -t set,get -n 400 -c 1 -r 100000 -q
```

---

## 2. Embedded Engine Shootout (`go test -bench=BenchmarkShootout -benchmem -benchtime=500ms`)

All embedded tests run directly through `engine.Engine` with durability enabled (`SyncOnWrite: true` on `bitcask`; WAL `fsync` on `ryudb`):

| Benchmark | `bitcask` Latency | `bitcask` Memory / Allocs | `ryudb` Latency | `ryudb` Memory / Allocs | Relative Ratio (`bitcask` speed) |
|---|---|---|---|---|---|
| `BenchmarkShootout_Put` | **4,233,362 ns/op** (`~4.23 ms`) | `499 B/op`, `5 allocs/op` | 7,959,488 ns/op (`~7.96 ms`) | `5,660 B/op`, `42 allocs/op` | **~1.9x faster**, **11.3x less RAM** |
| `BenchmarkShootout_ParallelPut` *(12 workers, disjoint keys)* | **980,832 ns/op** (`~0.98 ms`) | `571 B/op`, `7 allocs/op` | 7,988,259 ns/op (`~7.99 ms`) | `5,390 B/op`, `44 allocs/op` | **~8.1x faster**, **9.4x less RAM** |
| `BenchmarkShootout_Get` *(1,000-key dataset)* | **780.5 ns/op** (`~1.28M ops/s`) | `104 B/op`, `2 allocs/op` | 5,168,509 ns/op (`~5.17 ms`) | `1,930 B/op`, `30 allocs/op` | **~6,622x faster**, **18.6x less RAM** |
| `BenchmarkShootout_Batch10` *(10 keys/batch)* | **11,324,241 ns/op** (`~11.32 ms`) | `4,015 B/op`, `59 allocs/op` | 88,329,867 ns/op (`~88.33 ms`) | `51,142 B/op`, `378 allocs/op` | **~7.8x faster**, **12.7x less RAM** |
| `BenchmarkShootout_ColdStartup_1000Keys` *(post-`Compact()`)* | **413,002 ns/op** (`~0.41 ms`) | `832,192 B/op`, `3,070 allocs/op` | 2,909,611 ns/op (`~2.91 ms`) | `3,558,889 B/op`, `1,693 allocs/op` | **~7.0x faster**, **4.3x less RAM** |

### Subsystem Breakdown: Why These Numbers Happen

1. **Single Durable `Put` (`4.23 ms` vs `7.96 ms`)**
   * **Bitcask (`bigcat`):** Pre-serializes a single 21-byte header + CRC32 record outside the write lock, appends once, and issues **1 `fsync(2)`** (~4 ms physical SSD flush latency).
   * **RyuDB (`ryu-db`):** On each write transaction, `BufferManager.FetchPageForWrite` writes a **4KB `LogOpFullPage` backup + `fsync(2)`** when dirtying a clean page, `upsertCell` writes a **`LogOpInsert` + `fsync(2)`**, and `Commit` writes a **`LogOpCommit` + `fsync(2)`** — multiplying physical disk sync barriers per write.

2. **Parallel `Put` (`0.98 ms` vs `7.99 ms` — Coalescing vs Contention)**
   * **Bitcask:** Adaptive `GroupCommitter` drains concurrent callers into one sequential OS `Write` followed by **one shared `fsync(2)`**, cutting effective per-op latency from `~4.23 ms` down to `~0.98 ms` under 12 parallel workers.
   * **RyuDB:** Each goroutine synchronizes its own WAL appends individually and acquires page write latches (`FetchPageForWrite`) inside the B-Tree.
   * **Semantic difference observed during benchmarking:** When 12 concurrent goroutines wrote to the *same* shared key set (`pkey:0000`), RyuDB's MVCC First-Updater-Wins immediately rejected concurrent writers with `ErrWriteConflict`, whereas Bitcask cleanly applied last-write-wins overwrites. The benchmark uses per-worker disjoint key prefixes to compare non-conflicting parallel write throughput fairly.

3. **Point `Get` (`780.5 ns` vs `5.17 ms` — Zero-Sync Lookup vs Read-Transaction WAL Commit)**
   * **Bitcask:** Pure in-memory `KeyDir` hash lookup followed by **1 stateless `pread(2)`** directly into the data file (`0` fsyncs, `0` global locks held during disk read, `780.5 ns/op` $\approx$ **1.28M reads/sec**).
   * **RyuDB:** PolyKV's benchmark uncovered a real implementation bottleneck in `pkg/ryudb.DB.Get`: `Get` currently opens an auto-commit MVCC transaction (`Begin` $\rightarrow$ `FindLatest` $\rightarrow$ `Commit`), and `BTree.Commit()` unconditionally appends `LogOpCommit` + calls `wal.file.Sync()` **even for read-only transactions**! That adds a full `~5 ms` SSD `fsync` onto every standalone `Get`. (Inside an already-open `BEGIN ... GET ... COMMIT` transaction on a pinned buffer pool, point reads avoid committing per read.)

4. **Atomic 10-Key Batch (`11.32 ms` vs `88.33 ms`)**
   * **Bitcask (`WriteBatch`):** Serializes all 10 entries in memory, deduplicates repeated keys, appends them in **one contiguous `Write`**, and flushes with **one `fsync(2)`**.
   * **RyuDB (`Tx` batch):** Currently calls `wal.Append` (`w.file.Sync()`) inside `upsertCell` for *each* of the 10 key writes plus `LogOpCommit` at the end (~11 `fsync` barriers total).

5. **Cold Startup Recovery (`0.41 ms` vs `2.91 ms`)**
   * **Bitcask:** After `Compact()` (`Merge()`), Bitcask loads companion `.hint` files containing only `(Timestamp, KeySize, ValueSize, RecordOffset, Key)` metadata, skipping 100% of value payloads on disk (`0.41 ms`, `~813 KB` allocated).
   * **RyuDB:** Opens `.wal` + `.db`, parses `checkpoint.meta`, and runs the 3-phase **ARIES Recovery** scan (`Analysis` $\rightarrow$ `Redo` $\rightarrow$ `Undo`) before reading Page 0 (Meta Page) to locate the root page.

---

## 3. Live TCP `redis-benchmark` Shootout

Measured over loopback TCP against compiled `./bin/polykv`:

### Bitcask (`-engine=bitcask`)

| Mode | Concurrency / Batching | `SET` | `GET` | `MSET` *(10 keys/req)* |
|---|---|---|---|---|
| **Durable (`-sync=true`)** | `-c 20 -n 2000` | **1,501.50 req/sec** | **76,923.08 req/sec** | **1,622.06 req/sec** *(~16.2k keys/s)* |
| **Page Cache (`-sync=false`)** | `-c 50 -n 20000` | **80,321.29 req/sec** | **81,300.81 req/sec** | **65,573.77 req/sec** *(~655.7k keys/s)* |
| **Pipelined (`-sync=false`, `-P 16`)** | `-c 50 -n 50000 -P 16` | — | **584,186.00 req/sec** | — |

### RyuDB (`-engine=ryudb`)

| Mode | Concurrency | `SET` | `GET` | `MSET` *(10 keys/req)* |
|---|---|---|---|---|
| **Durable WAL (`-c 1`)** | Single client (`-r 100000`) | **132.36 req/sec** | **270.09 req/sec** | **18.22 req/sec** *(~182 keys/s)* |
| **Durable WAL (`-c 10`)** | 10 concurrent clients | *(see MVCC note)* | **206.10 req/sec** | — |

> **MVCC Note on Concurrent TCP Writes:** Under random key benchmarks (`redis-benchmark -r`), high client concurrency causes deliberate `write-write conflict` aborts when multiple clients pick the same key concurrently. Single-client (`-c 1`) measures raw WAL + B-Tree page-latching cost without hot-key aborts.

---

## 4. Architectural Selection Guide & Future Tuning Opportunities

### When to Choose Each Engine
* **Choose `bitcask` (`github.com/MonarchRyuzaki/bigcat`)** when your key metadata (`KeyDir`) fits comfortably in RAM and you want **maximum write throughput**, sub-millisecond pipelined reads (`>580k req/sec`), coalesced durable `fsync` scaling (`~13k+ ops/s` under heavy contention), and ultra-fast `.hint` reboots.
* **Choose `ryudb` (`github.com/MonarchRyuzaki/ryu-db`)** when you require **interactive ACID transactions** (`BEGIN`/`COMMIT`/`ROLLBACK` & `MULTI`/`EXEC`), **MVCC snapshot isolation** with write-write conflict detection, large-value **overflow pages**, or a bounded **4KB Buffer Pool** for datasets that exceed available RAM.

### Concrete Bottlenecks Surfaced by PolyKV
Testing both engines side-by-side in PolyKV immediately pinpoints two high-ROI optimizations for future `ryu-db` work:
1. **Skip `LogOpCommit` WAL `fsync` for read-only transactions (`Get` / `Keys`):** Only transactions that actually dirty pages / append WAL mutations need a durable commit record; skipping `LogOpCommit` on read-only snapshots would eliminate the `~5 ms` `fsync` penalty on `ryudb.Get`.
2. **Defer WAL `fsync` inside multi-statement transactions:** Flushing the WAL once at `Commit()` (group/batch WAL sync) instead of calling `file.Sync()` per individual `upsertCell` would raise multi-key `MSET` / `Batch10` throughput by roughly an order of magnitude without sacrificing ARIES durability on `Commit()`.
