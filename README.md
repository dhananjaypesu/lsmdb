# lsmdb

An embedded key-value storage engine built on a **log-structured merge-tree**, written from scratch
in Go with **zero external dependencies**.

Skip-list memtable, crash-safe write-ahead log, block-structured SSTables with bloom filters,
leveled compaction, MVCC snapshots, and ordered range iteration.

![CI](https://github.com/dhananjaypesu/lsmdb/actions/workflows/ci.yml/badge.svg)

---

## Why an LSM tree

A B-tree updates data in place, so a random write costs a random disk seek. An LSM tree refuses to
do that: every write is appended to a log and a sorted in-memory table, and nothing on disk is ever
modified. That makes writes fast and sequential, and defers the cost — a key's versions pile up
across levels, and background compaction reconciles them later.

The interesting part of building one is that the deferral is not free. It shows up as three
tensions the design has to answer:

| | Cost | What this engine does about it |
|---|---|---|
| **Read amplification** | A key may live in any level, so a read consults several files | Bloom filters skip tables that cannot hold the key; disjoint levels allow binary search |
| **Write amplification** | Compaction rewrites data repeatedly as it moves down | Leveled compaction with a 10× size ratio, measured at **4.5×** on the benchmark below |
| **Space amplification** | Old versions and tombstones linger | Compaction drops shadowed versions, and tombstones once they reach the bottom level |

## Architecture

```mermaid
flowchart TB
    W[Write] --> WAL[(write-ahead log<br/>append-only, CRC per record)]
    W --> MT[memtable<br/>skip list, sorted]
    MT -->|full: frozen| IMM[immutable memtable]
    IMM -->|flush| L0
    subgraph Disk["on-disk levels"]
        direction TB
        L0["level 0 — overlapping ranges<br/>searched newest first"]
        L1["level 1 — disjoint, 10 MB budget"]
        L2["level 2 — disjoint, 100 MB budget"]
        LN["level N — ×10 each level"]
        L0 -->|compaction| L1 -->|compaction| L2 --> LN
    end
    R[Read] --> MT
    R --> IMM
    R --> Disk
```

A read walks these sources newest-first and stops at the first one that knows the key — including
when what it knows is a tombstone. Stopping there is what keeps a delete from exposing the older
value sitting underneath it.

```
internal/keys/      internal key encoding: user key + sequence + kind (MVCC)
internal/memtable/  skip list with lock-free reads alongside a single writer
internal/wal/       write-ahead log, CRC per record, torn-tail repair
internal/sstable/   block format, block index, bloom filter, footer
internal/merge/     heap merge across memtable and every level
internal/version/   level structure and atomically-rewritten manifest
internal/batch/     atomic write batches
cmd/lsmbench/       benchmark harness
```

## Usage

```go
db, err := lsmdb.Open("./data", lsmdb.DefaultOptions())
defer db.Close()

db.Set([]byte("city"), []byte("bengaluru"))
value, err := db.Get([]byte("city"))   // ErrNotFound if absent or deleted
db.Delete([]byte("city"))

// Batches are atomic: a crash replays all of it or none of it.
b := lsmdb.NewBatch()
b.Set([]byte("a"), []byte("1"))
b.Delete([]byte("b"))
db.Write(b)

// A snapshot is a stable read view; compaction will not discard what it can see.
snap := db.NewSnapshot()
defer snap.Close()
old, _ := snap.Get([]byte("city"))

// Ordered iteration, tombstones already resolved away.
it, _ := db.NewIter()
defer it.Close()
for ok := it.Seek([]byte("key100")); ok; ok = it.Next() {
    fmt.Printf("%s = %s\n", it.Key(), it.Value())
}
```

## Benchmarks

Apple M2 (8 cores), macOS 26.5, Go 1.26. 200,000 keys, 100-byte values, 4 MB memtable.
Reproduce with `make bench`.

| Workload | Throughput | p50 | p99 |
|---|---:|---:|---:|
| Sequential write | 387,378 ops/s | 2 µs | 5 µs |
| Batched write (100/batch) | 1,112,110 ops/s | 31 µs | 1.12 ms |
| Random overwrite | 233,011 ops/s | 2 µs | 11 µs |
| Point read — hit | 530,486 ops/s | 1 µs | 9 µs |
| Point read — miss | 3,448,717 ops/s | <1 µs | 2 µs |
| Full scan | 11.6M keys/s | — | — |

Final shape: 3 tables at level 1 (9.5 MB), 10 at level 2 (41.1 MB). **Write amplification 4.50×** —
58.7 MB of user data produced 58.7 MB of log and 205.5 MB of tables.

### Reads that miss are 6.5× faster than reads that hit

That inversion is the bloom filter earning its place. A hit has to locate and read a 4 KB data
block; a miss is rejected by about seven bit tests per table and never touches the disk at all.

Measuring this correctly took a second attempt. The first version probed keys like `absent000123`,
which sort *outside* the stored key range — so each level's min/max check rejected them before the
filter was ever consulted, and the benchmark reported a number that had nothing to do with bloom
filters. The benchmark now stores only even-numbered keys and probes the odd ones, so every probe
falls inside every table's range and the filter is genuinely what does the rejecting. Measured
false-positive rate is **0.70%** against a ~1% design target (10 bits/key, 7 probes).

### Durability costs three milliseconds, unless you batch

With `Sync: true` the log is fsynced before a write is acknowledged, which is what makes it survive
power loss. On this machine a flush costs ~3 ms, and single writes collapse accordingly:

| Mode (fsync on) | Throughput | p50 |
|---|---:|---:|
| One write per call | 338 ops/s | 3.00 ms |
| Batched, 100 per call | **30,479 ops/s** | 3.02 ms |

The per-call latency is identical — it is the same single flush either way. Batching just amortizes
it across 100 writes instead of 1, for **90×** the throughput at no cost in durability. This is why
`Write(*Batch)` is the primary API and `Set` is a convenience wrapper around it.

## Testing

```bash
make race     # full suite under the race detector
make cover
```

**54 tests, 73% statement coverage**, all run under `-race`, with the property and recovery tests
repeated `-count=5` in CI.

The test that carries the most weight is **`TestRandomizedAgainstReferenceModel`**. A storage engine
has too many interacting parts — memtable, log, tables, levels, compaction — for hand-picked cases
to cover the space; a bug surfaces as one wrong answer among thousands of right ones. So it runs
**30,000 random mixed operations** against a plain Go map with a 16 KB memtable, which keeps flushes
and compactions running constantly underneath, and requires exact agreement three times over: live,
after a full compaction, and after closing and reopening the database.

Others worth naming:

- **`TestRecoveryAfterCrash`** — abandons the database the way power loss would (log fsynced,
  nothing flushed, manifest never updated) and requires all 1,500 writes back from the log alone.
- **`TestDeleteSurvivesFlushAndCompaction`** — a value and its tombstone in separate tables;
  compaction must not resurrect the value by dropping the tombstone too early.
- **`TestSnapshotIsolation`** — a snapshot's version must survive a compaction that would otherwise
  reclaim it.
- **`TestTornTailIsDroppedNotReported` / `TestRepairTruncatesPartialRecord`** — a half-written tail is
  expected after a crash, not corruption: it is dropped, trimmed, and the log stays appendable.
- **`TestConcurrentReadsDuringWrites`** — many readers against the skip list with no reader-side
  lock, which is where an unsafe publish would show up under `-race`.
- **`TestBloomFilterRejectsAbsentKeys`** — asserts zero false negatives, since a false negative
  would silently lose data rather than merely cost a read.

## Design notes and limitations

Stated plainly, since they are the honest boundary of the project:

- **The manifest is rewritten whole, not as an edit log.** LevelDB appends compaction edits to a
  MANIFEST log and only occasionally rewrites it; this rewrites a small JSON file atomically on
  every change. Simpler and correct, but it would not scale to a very large level structure.
- **No block cache.** Every point read that misses the filter reads its data block from the OS page
  cache. A real engine caches decoded blocks.
- **No compression.** Blocks are stored raw; Snappy or Zstd would cut table bytes substantially.
- **No prefix compression inside blocks.** Keys are stored whole, which costs space on the sorted,
  highly-similar keys an LSM tree tends to hold.
- **Compaction picks the first table at a level**, not the one with the least overlap, and runs one
  job at a time. Better selection and parallel compaction are the obvious next steps.
- **Single process.** No file locking prevents two processes opening the same directory.

## References

- O'Neil et al., [*The Log-Structured Merge-Tree*](https://www.cs.umb.edu/~poneil/lsmtree.pdf) (1996)
- [LevelDB implementation notes](https://github.com/google/leveldb/blob/main/doc/impl.md)
- Bloom, *Space/Time Trade-offs in Hash Coding with Allowable Errors* (1970)

## License

MIT
