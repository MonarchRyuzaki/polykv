# PolyKV

A pluggable, multi-engine Redis RESP v2 key-value server and storage-engine lab in Go.

**PolyKV** separates the Redis wire protocol server from storage internals via a modular `engine.Engine` interface, allowing identical workloads and clients (`redis-cli`, `redis-benchmark`) to run seamlessly across fundamentally different storage architectures:

* **[BigCat](https://github.com/MonarchRyuzaki/bigcat) (`-engine=bitcask`):** Log-structured Bitcask storage with append-only multi-file rotation, in-memory `KeyDir`, 1-seek `pread(2)` reads, adaptive Group Commit, 4-phase compaction, and `.hint` fast startup.
* **[RyuDB](https://github.com/MonarchRyuzaki/ryu-db) (`-engine=ryudb`):** In-place 4KB page-based B-Tree with bounded Buffer Pool Manager, MVCC Snapshot Isolation, Overflow Pages, Vacuum, and ARIES WAL crash recovery.
* **Extensible by design:** Each backend owns its persistence format, recovery, concurrency control, and space reclamation (`Compact()`). Adding another engine (e.g., an LSM-Tree) only requires implementing `engine.Engine`.

[![Go Version](https://img.shields.io/badge/Go-1.27+-00ADD8?style=flat&logo=go)](https://golang.org)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

---

## Architecture

```text
                redis-cli / redis-benchmark / TCP Clients
                                    │
                            RESP v2 Wire Layer
                     (internal/resp + internal/server)
                                    │
                    ┌───────────────┴───────────────┐
                    │         engine.Engine         │
                    │  Put / Get / Delete / Batch   │
                    │  + KeyLister / Compactor / Tx │
                    └───────────────┬───────────────┘
                                    │
             ┌──────────────────────┴──────────────────────┐
             ▼                                             ▼
    engines/bitcask                                  engines/ryudb
   (MonarchRyuzaki/bigcat)                       (MonarchRyuzaki/ryu-db)
   • Append-only .data + .hint                   • 4KB Pages + Buffer Pool
   • In-memory KeyDir + 1 pread                  • WAL + ARIES Recovery
   • Adaptive GroupCommitter                     • MVCC Snapshot + First-Updater-Wins
   • 4-Phase Merge() GC                          • MVCC Vacuum() + Checkpoint()
```

### Engine Interface & Capabilities (`engine/engine.go`)

Every backend implements the core contract (`Put`, `Get`, `Delete`, `ApplyBatch`, `Close`, `Name`) and may opt into optional capability interfaces:

| Capability | Interface | Bitcask (`bigcat`) | RyuDB (`ryu-db`) |
|---|---|---|---|
| Core KV & Atomic Batch | `engine.Engine` | `WriteBatch` | Single MVCC `Tx` |
| Key Enumeration (`KEYS`) | `engine.KeyLister` | Sorted `KeyDir.Keys()` | Sorted cross-leaf MVCC DFS |
| Space Reclamation (`COMPACT`) | `engine.Compactor` | 4-phase `Merge()` + `.hint` | MVCC `Vacuum()` + WAL `Checkpoint()` |
| ACID Transactions (`MULTI`/`EXEC`/`BEGIN`/`COMMIT`/`ROLLBACK`) | `engine.Transactional` | Rejected (`-ERR transactions not supported`) | Full MVCC snapshot isolation & rollback |

---

## Getting Started

### Build & Run
```bash
git clone https://github.com/MonarchRyuzaki/polykv.git
cd polykv
go build -o bin/polykv ./cmd/polykv

# Run with BigCat (Bitcask) backend:
./bin/polykv -engine=bitcask -port=6380 -dir=./data-bitcask

# Swap seamlessly to RyuDB (B-Tree + MVCC + ARIES) backend:
./bin/polykv -engine=ryudb -port=6380 -dir=./data-ryudb
```

### CLI Flags
| Flag | Default | Backend | Description |
|---|---|---|---|
| `-engine` | `bitcask` | Both | Active storage engine (`bitcask` or `ryudb`) |
| `-port` | `6380` | Both | TCP port for the RESP v2 server |
| `-dir` | `./data` | Both | Directory for engine storage files |
| `-sync` | `true` | `bitcask` | Call `fsync(2)` per GroupCommitter batch |
| `-max-file-size` | `67108864` | `bitcask` | Max active `.data` segment bytes before rotation |
| `-compact-interval` | `5m` | `bitcask` | Periodic auto-compaction check interval |
| `-compact-min-files` | `4` | `bitcask` | Min sealed segments before auto-compaction |
| `-compact-dead-ratio` | `0.4` | `bitcask` | Min dead-space ratio before auto-compaction |
| `-checkpoint-interval` | `30s` | `ryudb` | Fuzzy ARIES WAL checkpoint interval |
| `-vacuum-interval` | `10s` | `ryudb` | Background MVCC vacuum interval |

---

## Supported RESP Commands

| Command | Description |
|---|---|
| `PING [msg]` | Connectivity check |
| `SET key value` | Insert or overwrite key |
| `MSET k1 v1 [k2 v2 ...]` | Atomic multi-key write (`WriteBatch` on Bitcask; single ACID `Tx` on RyuDB) |
| `GET key` | Fetch value (returns `$-1` when absent) |
| `DEL k1 [k2 ...]` | Delete keys, returning count of removed live keys |
| `KEYS [pattern]` | Glob-filtered sorted active keys (`KeyLister`) |
| `COMPACT` | Engine-owned GC (`Merge()` on Bitcask; `Vacuum()` + `Checkpoint()` on RyuDB) |
| `MULTI` / `EXEC` / `DISCARD` | Queued ACID transactions (`engine.Transactional` backends like `ryudb`; rejected cleanly on `bitcask`) |
| `BEGIN` / `COMMIT` / `ROLLBACK` | Interactive MVCC transactions (`engine.Transactional` backends like `ryudb`; rejected cleanly on `bitcask`) |
| `ENGINE` / `INFO` | Reports active backend name and capability flags |
| `COMMAND` / `CONFIG GET` / `QUIT` | Client handshake (`redis-cli` / `redis-benchmark`) and clean disconnect |

### Example: Interactive MVCC Conflict Detection (`-engine=ryudb`)
```text
# Client 1                                # Client 2
127.0.0.1:6380> BEGIN                     127.0.0.1:6380> BEGIN
OK                                        OK
127.0.0.1:6380> SET acct "200"
OK
                                          127.0.0.1:6380> SET acct "300"
                                          (error) ERR write-write conflict: ...
127.0.0.1:6380> COMMIT
OK
```

---

## Head-to-Head Engine Shootout

Measured on an **AMD Ryzen 5 5600H (Linux amd64)** running identical embedded workloads (`bench/shootout_test.go`, `-benchtime=500ms`) and live loopback TCP `redis-benchmark` against `./bin/polykv`.

> **Full analysis, reproduction steps, and syscall/WAL breakdowns:** see **[docs/BENCHMARKS.md](docs/BENCHMARKS.md)**.

### 1. Embedded Engine Benchmark (`go test -bench=BenchmarkShootout -benchmem`)

| Workload | Bitcask (`bigcat`) | RyuDB (`ryu-db`) | Relative Ratio | Why They Differ |
|---|---|---|---|---|
| **Single Durable `Put`** | **4.23 ms/op** (`499 B`, `5 allocs`) | 7.96 ms/op (`5,660 B`, `42 allocs`) | **~1.9x faster**, **11.3x less RAM** | Bitcask writes 1 sequential record + 1 `fsync`; RyuDB writes Full-Page Backup + Insert WAL + Commit WAL (`fsync` each) |
| **Parallel `Put` (12 threads)** | **0.98 ms/op** (`571 B`, `7 allocs`) | 7.99 ms/op (`5,390 B`, `44 allocs`) | **~8.1x faster**, **9.4x less RAM** | Bitcask `GroupCommitter` coalesces 12 concurrent threads into 1 shared `fsync`; RyuDB latches B-Tree pages + syncs WAL independently |
| **Point `Get` (1k keys)** | **780.5 ns/op** (`104 B`, `2 allocs`) | 5.17 ms/op (`1,930 B`, `30 allocs`) | **~6,622x faster**, **18.6x less RAM** | Bitcask executes 1 stateless `pread(2)` via RAM `KeyDir`; `ryudb.Get` currently appends & `fsync`s a `LogOpCommit` record per read tx |
| **Atomic 10-Key Batch** | **11.32 ms/op** (`4,015 B`, `59 allocs`) | 88.33 ms/op (`51,142 B`, `378 allocs`) | **~7.8x faster**, **12.7x less RAM** | Bitcask flushes all 10 records in 1 contiguous write + 1 `fsync`; RyuDB syncs the WAL per cell mutation |
| **Cold Startup (1k keys, post-`Compact`)** | **0.41 ms/op** (`832 KB`, `3,070 allocs`) | 2.91 ms/op (`3.56 MB`, `1,693 allocs`) | **~7.0x faster**, **4.3x less RAM** | Bitcask reads compact `.hint` index headers skipping values; RyuDB runs 3-phase ARIES recovery (Analysis/Redo/Undo) |

### 2. Live TCP `redis-benchmark` Over Loopback

| Backend & Mode | `SET` | `GET` | `MSET` *(10 keys/req)* | Notes |
|---|---|---|---|---|
| **Bitcask (`-sync=true`, `-c 20`)** | **1,501.50 req/s** | **76,923.08 req/s** | **1,622.06 req/s** *(~16.2k keys/s)* | Strict durability via GroupCommitter coalesced `fsync` |
| **Bitcask (`-sync=false`, `-c 50`)** | **80,321.29 req/s** | **81,300.81 req/s** | **65,573.77 req/s** *(~655.7k keys/s)* | Page cache writes; **`-P 16` pipelined `GET` reaches `584,186 req/s`** |
| **RyuDB (ARIES WAL, `-c 1`)** | **132.36 req/s** | **270.09 req/s** | **18.22 req/s** *(~182 keys/s)* | Full 4KB B-Tree + WAL `fsync` per op (`-c 10` `GET`: `206.10 req/s`) |

### Engineering Takeaways: Which Backend Fits What?
* **Choose `bitcask` (`bigcat`)** for maximum read/write throughput, coalesced durable `GroupCommitter` scaling, `>580k req/s` pipelined reads, and sub-millisecond `.hint` cold startups — **as long as the key index (`KeyDir`) fits in RAM**.
* **Choose `ryudb` (`ryu-db`)** for interactive **ACID transactions** (`BEGIN`/`COMMIT`/`ROLLBACK`, `MULTI`/`EXEC`), **MVCC snapshot isolation** with `write-write conflict` aborts, large-value overflow chains, and a bounded **4KB Buffer Pool** when datasets exceed RAM.
* *Bonus insight from PolyKV:* Side-by-side profiling also highlighted how skipping `LogOpCommit` `fsync` on read-only RyuDB transactions and batching WAL syncs until `Commit()` would close much of the read/batch latency gap cleanly.

---

## Testing
```bash
go vet ./...
go test -race -count=1 ./...
```

## License
[MIT](LICENSE)
