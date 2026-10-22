// Package lsmdb is an embedded key-value store built on a log-structured
// merge-tree.
//
// The design trades read work for write speed. A write goes to an append-only
// log and an in-memory table — no seeks, no in-place update — and the cost is
// deferred: a key's versions accumulate across levels and are reconciled later
// by background compaction. Reads pay for that by consulting several sources,
// which bloom filters and a bounded level count keep cheap.
package lsmdb

import (
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/dhananjaypesu/lsmdb/internal/batch"
	"github.com/dhananjaypesu/lsmdb/internal/keys"
	"github.com/dhananjaypesu/lsmdb/internal/memtable"
	"github.com/dhananjaypesu/lsmdb/internal/version"
	"github.com/dhananjaypesu/lsmdb/internal/wal"
)

// ErrNotFound is returned by Get when a key has no visible value.
var ErrNotFound = errors.New("lsmdb: key not found")

// ErrClosed is returned once the database has been closed.
var ErrClosed = errors.New("lsmdb: database is closed")

// Batch is the atomic unit of writing.
type Batch = batch.Batch

// NewBatch returns an empty write batch.
func NewBatch() *Batch { return batch.New() }

// Options configures a database.
type Options struct {
	// MemtableSize is the byte threshold at which the active memtable is
	// frozen and flushed to a level-0 table.
	MemtableSize int64

	// Sync fsyncs the write-ahead log before acknowledging each write. This is
	// what makes a write survive power loss; turning it off makes writes far
	// faster and loses recently acknowledged data on a crash.
	Sync bool

	// DisableAutoCompaction stops the background worker. Tests use it to make
	// compaction deterministic.
	DisableAutoCompaction bool
}

// DefaultOptions returns durable, generally sensible settings.
func DefaultOptions() Options {
	return Options{MemtableSize: 4 << 20, Sync: true}
}

// DB is an open database.
type DB struct {
	dir  string
	opts Options

	// mu guards the mutable engine state below.
	mu      sync.RWMutex
	mem     *memtable.Memtable
	imm     []*memtable.Memtable // frozen, awaiting flush
	current *version.Version
	nextNum uint64
	lastSeq uint64
	logw    *wal.Writer
	closed  bool

	// writeMu serializes writers so sequence numbers and log records are
	// assigned in the same order.
	writeMu sync.Mutex

	cache *tableCache

	snapMu    sync.Mutex
	snapshots map[*Snapshot]struct{}

	// pinMu guards superseded versions that readers still hold and the
	// retired tables waiting for those readers to finish (see pin.go).
	// Lock order: db.mu before pinMu.
	pinMu           sync.Mutex
	superseded      []*version.Version
	pendingObsolete []uint64
	pendingCount    atomic.Int64

	// workMu serializes flushes and compactions. Both rewrite the level
	// structure and the manifest, and a caller's Flush or Compact must not
	// run concurrently with the background worker doing the same thing.
	workMu sync.Mutex

	compactCh chan struct{}
	closeCh   chan struct{}
	wg        sync.WaitGroup

	bgMu  sync.Mutex
	bgErr error

	// Byte counters for write amplification: how much the engine actually
	// writes to disk per byte the caller hands it. An LSM tree rewrites data
	// during compaction, so this ratio is the real cost of its fast writes.
	userBytes  atomic.Int64
	walBytes   atomic.Int64
	tableBytes atomic.Int64
}

// Open opens or creates a database in dir.
func Open(dir string, opts Options) (*DB, error) {
	if opts.MemtableSize <= 0 {
		opts.MemtableSize = 4 << 20
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	manifest, err := version.Load(dir)
	if err != nil {
		return nil, err
	}

	cur := version.NewVersion()
	copy(cur.Levels, manifest.Levels)
	for i := range cur.Levels {
		cur.SortLevel(i)
	}

	db := &DB{
		dir:       dir,
		opts:      opts,
		current:   cur,
		nextNum:   manifest.NextFileNum,
		lastSeq:   manifest.LastSequence,
		cache:     newTableCache(dir),
		snapshots: make(map[*Snapshot]struct{}),
		compactCh: make(chan struct{}, 1),
		closeCh:   make(chan struct{}),
	}

	// Rebuild the memtable that was lost on the last shutdown or crash by
	// replaying every log segment the manifest still considers live.
	logNum := manifest.LogNum
	db.mem = memtable.New(logNum)
	replayed, err := db.replayLogs(logNum)
	if err != nil {
		return nil, err
	}

	// Start a fresh log segment so recovery never appends to a segment it
	// just replayed.
	db.nextNum = max64(db.nextNum, logNum+1)
	newLogNum := db.nextNum
	db.nextNum++
	w, err := wal.Create(dir, newLogNum)
	if err != nil {
		return nil, err
	}
	db.logw = w

	// The replayed records now live in a memtable tied to the new log, so the
	// old segments are only still needed until that memtable is flushed.
	if replayed > 0 {
		db.imm = append(db.imm, db.mem)
		db.mem = memtable.New(newLogNum)
	} else {
		db.mem = memtable.New(newLogNum)
	}

	if err := db.saveManifest(); err != nil {
		return nil, err
	}
	db.removeStaleLogs()

	db.wg.Add(1)
	go db.backgroundLoop()
	db.triggerCompaction()

	return db, nil
}

// replayLogs replays every segment at or after fromNum into db.mem.
func (db *DB) replayLogs(fromNum uint64) (int, error) {
	entries, err := os.ReadDir(db.dir)
	if err != nil {
		return 0, err
	}
	var nums []uint64
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".log") {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSuffix(name, ".log"), 10, 64)
		if err != nil || n < fromNum {
			continue
		}
		nums = append(nums, n)
	}
	sort.Slice(nums, func(i, j int) bool { return nums[i] < nums[j] })

	total := 0
	for _, n := range nums {
		path := wal.SegmentPath(db.dir, n)
		// Trim any partial record a crash left behind before reading.
		if err := wal.Repair(path); err != nil {
			return total, err
		}
		r, err := wal.Open(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return total, err
		}
		for {
			payload, ok, err := r.Next()
			if err != nil {
				r.Close()
				return total, err
			}
			if !ok {
				break
			}
			recs, err := batch.Decode(payload)
			if err != nil {
				// A record that passed its checksum but will not decode is
				// real corruption, not a torn tail.
				r.Close()
				return total, fmt.Errorf("lsmdb: replaying %s: %w", path, err)
			}
			for _, rec := range recs {
				db.mem.Add(rec.Seq, rec.Kind, rec.Key, rec.Value)
				if rec.Seq > db.lastSeq {
					db.lastSeq = rec.Seq
				}
				total++
			}
		}
		r.Close()
	}
	return total, nil
}

// saveManifest persists the level structure. Callers must not hold db.mu.
func (db *DB) saveManifest() error {
	db.mu.RLock()
	m := &version.Manifest{
		NextFileNum:  db.nextNum,
		LastSequence: db.lastSeq,
		LogNum:       db.oldestUnflushedLogLocked(),
		Levels:       db.current.Clone().Levels,
	}
	db.mu.RUnlock()
	return version.Save(db.dir, m)
}

// oldestUnflushedLogLocked is the first log segment recovery must replay: the
// oldest one backing a memtable whose contents are not yet in a table.
//
// Recording the active log here instead would be wrong whenever a frozen
// memtable is still waiting to flush: its records live only in an older
// segment, and a reopen that started from the active one would skip them.
// The caller must hold db.mu.
func (db *DB) oldestUnflushedLogLocked() uint64 {
	oldest := db.mem.LogNum()
	for _, m := range db.imm {
		if m.LogNum() < oldest {
			oldest = m.LogNum()
		}
	}
	return oldest
}

// ---------------------------------------------------------------------------
// Writes
// ---------------------------------------------------------------------------

// Set writes a key.
func (db *DB) Set(key, value []byte) error {
	b := batch.New()
	b.Set(key, value)
	return db.Write(b)
}

// Delete removes a key by writing a tombstone. The key's older versions stay
// on disk until compaction reaches them.
func (db *DB) Delete(key []byte) error {
	b := batch.New()
	b.Delete(key)
	return db.Write(b)
}

// Write applies a batch atomically.
func (db *DB) Write(b *Batch) error {
	if b.Empty() {
		return nil
	}
	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	if err := db.checkBackgroundError(); err != nil {
		return err
	}

	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return ErrClosed
	}
	if err := db.rotateIfFullLocked(); err != nil {
		db.mu.Unlock()
		return err
	}
	seq := db.lastSeq + 1
	logw := db.logw
	db.mu.Unlock()

	// The log record goes down before the memtable is touched. That ordering
	// is what makes the write recoverable: anything visible to a reader has
	// already been written to the log.
	payload := b.Encode(seq)
	db.userBytes.Add(int64(b.Size()))
	db.walBytes.Add(int64(len(payload)))
	if err := logw.Write(payload); err != nil {
		return err
	}
	if db.opts.Sync {
		if err := logw.Sync(); err != nil {
			return err
		}
	} else if err := logw.Flush(); err != nil {
		return err
	}

	recs, err := batch.Decode(payload)
	if err != nil {
		return err
	}

	db.mu.Lock()
	for _, r := range recs {
		db.mem.Add(r.Seq, r.Kind, r.Key, r.Value)
	}
	db.lastSeq = seq + uint64(b.Count()) - 1
	needsFlush := db.mem.ApproxSize() >= db.opts.MemtableSize
	db.mu.Unlock()

	if needsFlush {
		db.triggerCompaction()
	}
	return nil
}

// rotateIfFullLocked freezes the memtable and starts a new log segment when
// the active memtable has grown past its budget. db.mu must be held.
func (db *DB) rotateIfFullLocked() error {
	if db.mem.ApproxSize() < db.opts.MemtableSize {
		return nil
	}
	return db.rotateLocked()
}

// rotateLocked freezes the active memtable unconditionally and opens a fresh
// log segment for the new one. db.mu must be held.
func (db *DB) rotateLocked() error {
	newLogNum := db.nextNum
	db.nextNum++
	w, err := wal.Create(db.dir, newLogNum)
	if err != nil {
		return err
	}
	if err := db.logw.Close(); err != nil {
		w.Close()
		return err
	}
	db.logw = w
	db.imm = append(db.imm, db.mem)
	db.mem = memtable.New(newLogNum)
	return nil
}

// ---------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------

// Get returns the current value for key, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) {
	db.mu.RLock()
	seq := db.lastSeq
	db.mu.RUnlock()
	return db.getAt(key, seq)
}

// getAt reads the newest version of key visible at snapshot seq.
//
// Sources are consulted newest first — memtable, frozen memtables, level 0
// back to front, then each level below. The first source that knows about the
// key wins, including when what it knows is a tombstone: stopping there is
// what prevents a delete from exposing an older value hiding underneath.
func (db *DB) getAt(key []byte, seq uint64) ([]byte, error) {
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return nil, ErrClosed
	}
	mem := db.mem
	imm := append([]*memtable.Memtable(nil), db.imm...)
	cur := db.pinCurrentLocked()
	db.mu.RUnlock()
	defer db.unpin(cur)

	if v, deleted, found := mem.Get(key, seq); found {
		if deleted {
			return nil, ErrNotFound
		}
		return append([]byte(nil), v...), nil
	}
	for i := len(imm) - 1; i >= 0; i-- {
		if v, deleted, found := imm[i].Get(key, seq); found {
			if deleted {
				return nil, ErrNotFound
			}
			return append([]byte(nil), v...), nil
		}
	}

	// Level 0 tables overlap, so they must be searched newest first.
	l0 := cur.Levels[0]
	for i := len(l0) - 1; i >= 0; i-- {
		v, deleted, found, err := db.searchTable(l0[i], key, seq)
		if err != nil {
			return nil, err
		}
		if found {
			if deleted {
				return nil, ErrNotFound
			}
			return v, nil
		}
	}

	// Deeper levels hold disjoint ranges, so at most one table per level can
	// contain the key and a binary search finds it.
	for level := 1; level < version.NumLevels; level++ {
		tables := cur.Levels[level]
		if len(tables) == 0 {
			continue
		}
		i := sort.Search(len(tables), func(i int) bool {
			return keys.CompareUser(keys.UserKey(tables[i].Largest), key) >= 0
		})
		if i >= len(tables) || !tables[i].MayContain(key) {
			continue
		}
		v, deleted, found, err := db.searchTable(tables[i], key, seq)
		if err != nil {
			return nil, err
		}
		if found {
			if deleted {
				return nil, ErrNotFound
			}
			return v, nil
		}
	}

	return nil, ErrNotFound
}

func (db *DB) searchTable(t version.Table, key []byte, seq uint64) ([]byte, bool, bool, error) {
	if !t.MayContain(key) {
		return nil, false, false, nil
	}
	r, err := db.cache.acquire(t.FileNum)
	if err != nil {
		return nil, false, false, err
	}
	defer db.cache.release(t.FileNum)

	v, deleted, found, err := r.Get(key, seq)
	if err != nil || !found || deleted {
		return nil, deleted, found, err
	}
	// The value points into a block buffer the caller does not own.
	return append([]byte(nil), v...), false, true, nil
}

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------

// Snapshot is a consistent read view fixed at a point in time. Compaction will
// not discard versions a live snapshot can still see.
type Snapshot struct {
	db  *DB
	seq uint64
}

// NewSnapshot pins the current state for repeatable reads.
func (db *DB) NewSnapshot() *Snapshot {
	db.mu.RLock()
	seq := db.lastSeq
	db.mu.RUnlock()

	s := &Snapshot{db: db, seq: seq}
	db.snapMu.Lock()
	db.snapshots[s] = struct{}{}
	db.snapMu.Unlock()
	return s
}

// Get reads through the snapshot.
func (s *Snapshot) Get(key []byte) ([]byte, error) { return s.db.getAt(key, s.seq) }

// Seq exposes the pinned sequence number.
func (s *Snapshot) Seq() uint64 { return s.seq }

// Close releases the snapshot, allowing compaction to reclaim versions it was
// holding open.
func (s *Snapshot) Close() {
	s.db.snapMu.Lock()
	delete(s.db.snapshots, s)
	s.db.snapMu.Unlock()
}

// oldestSnapshot is the lowest sequence number any live snapshot can see, or
// the current sequence when none are open.
func (db *DB) oldestSnapshot() uint64 {
	db.snapMu.Lock()
	defer db.snapMu.Unlock()

	db.mu.RLock()
	oldest := db.lastSeq
	db.mu.RUnlock()

	for s := range db.snapshots {
		if s.seq < oldest {
			oldest = s.seq
		}
	}
	return oldest
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

func (db *DB) checkBackgroundError() error {
	db.bgMu.Lock()
	defer db.bgMu.Unlock()
	return db.bgErr
}

func (db *DB) setBackgroundError(err error) {
	db.bgMu.Lock()
	if db.bgErr == nil {
		db.bgErr = err
	}
	db.bgMu.Unlock()
}

func (db *DB) triggerCompaction() {
	select {
	case db.compactCh <- struct{}{}:
	default: // one is already queued
	}
}

// Close flushes outstanding state and shuts the database down.
func (db *DB) Close() error {
	db.writeMu.Lock()
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		db.writeMu.Unlock()
		return nil
	}
	db.closed = true
	db.mu.Unlock()
	db.writeMu.Unlock()

	close(db.closeCh)
	db.wg.Wait()

	db.mu.Lock()
	err := db.logw.Close()
	db.mu.Unlock()

	if serr := db.saveManifest(); serr != nil && err == nil {
		err = serr
	}
	db.cache.closeAll()

	// Tables still waiting on a reader are already gone from the manifest;
	// with every reader closed above, nothing can need them any more.
	db.pinMu.Lock()
	for _, num := range db.pendingObsolete {
		if rerr := os.Remove(version.TablePath(db.dir, num)); rerr != nil && !os.IsNotExist(rerr) && err == nil {
			err = rerr
		}
	}
	db.pendingObsolete, db.superseded = nil, nil
	db.pendingCount.Store(0)
	db.pinMu.Unlock()
	return err
}

// Stats reports engine internals, for tests and the benchmark tool.
type Stats struct {
	MemtableBytes   int64
	FrozenMemtables int
	TablesPerLevel  []int
	BytesPerLevel   []int64
	LastSequence    uint64

	// UserBytes is what callers wrote; WALBytes and TableBytes are what the
	// engine wrote to disk on their behalf.
	UserBytes  int64
	WALBytes   int64
	TableBytes int64
}

// WriteAmplification is total bytes written to disk per byte of user data.
func (s Stats) WriteAmplification() float64 {
	if s.UserBytes == 0 {
		return 0
	}
	return float64(s.WALBytes+s.TableBytes) / float64(s.UserBytes)
}

func (db *DB) Stats() Stats {
	db.mu.RLock()
	defer db.mu.RUnlock()

	s := Stats{
		MemtableBytes:   db.mem.ApproxSize(),
		FrozenMemtables: len(db.imm),
		TablesPerLevel:  make([]int, version.NumLevels),
		BytesPerLevel:   make([]int64, version.NumLevels),
		LastSequence:    db.lastSeq,
		UserBytes:       db.userBytes.Load(),
		WALBytes:        db.walBytes.Load(),
		TableBytes:      db.tableBytes.Load(),
	}
	for i := 0; i < version.NumLevels; i++ {
		s.TablesPerLevel[i] = len(db.current.Levels[i])
		s.BytesPerLevel[i] = db.current.LevelSize(i)
	}
	return s
}

func max64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
