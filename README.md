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

## Head-to-Head Engine Shootout (`bench/shootout_test.go`)

Measured on **AMD Ryzen 5 5600H (Linux amd64)** using `go test -bench=BenchmarkShootout -benchmem -benchtime=500ms ./bench`:

| Workload | Bitcask (`bigcat`) | RyuDB (`ryu-db`) | Why They Differ |
|---|---|---|---|
| **Single Durable `Put`** | **3.85 ms/op** (`499 B`, `5 allocs`) | 8.22 ms/op (`5,982 B`, `43 allocs`) | Bitcask writes 1 sequential log record + 1 `fsync`; RyuDB writes Full-Page Backup + Insert WAL + Commit WAL (`fsync` each) |
| **Parallel `Put` (12 threads)** | **0.96 ms/op** (`568 B`, `7 allocs`) | 8.06 ms/op (`5,360 B`, `43 allocs`) | Bitcask's `GroupCommitter` coalesces concurrent `fsync(2)` calls across threads; RyuDB latches pages + syncs WAL per tx |
| **Point `Get`** | **823.5 ns/op** (`104 B`, `2 allocs`) | 7.21 ms/op (`1,865 B`, `30 allocs`) | Bitcask uses in-memory `KeyDir` + 1 stateless `pread(2)`; `ryudb.Get` currently wraps reads in a WAL-synced `Begin -> Commit` |
| **Atomic 10-Key Batch** | **6.58 ms/op** (`4,034 B`, `59 allocs`) | 98.23 ms/op (`53,919 B`, `411 allocs`) | Bitcask coalesces all 10 records into 1 write + 1 `fsync`; RyuDB appends & `fsync`s WAL per cell mutation |
| **Cold Startup (1,000 keys, post-compact)** | **0.46 ms/op** (`832 KB`) | 3.12 ms/op (`3.61 MB`) | Bitcask scans compact `.hint` index skipping payloads; RyuDB runs ARIES Analysis/Redo/Undo over WAL + meta |

### Architectural Takeaways
* **When `bitcask` wins:** Low-latency point lookups (~1.2M reads/sec embedded), high-concurrency durable ingest via `GroupCommitter`, and sub-millisecond `.hint` cold startups — **provided the key index fits in RAM**.
* **When `ryudb` wins:** Workloads requiring true interactive MVCC snapshot isolation (`BEGIN`/`COMMIT`/`ROLLBACK`), first-updater-wins conflict detection, large values spanning overflow pages, and a bounded 4KB Buffer Pool when datasets outgrow memory.

---

## Testing
```bash
go vet ./...
go test -race -count=1 ./...
```

## License
[MIT](LICENSE)
