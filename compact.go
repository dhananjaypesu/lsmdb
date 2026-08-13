package lsmdb

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/dhananjaypesu/lsmdb/internal/iter"
	"github.com/dhananjaypesu/lsmdb/internal/keys"
	"github.com/dhananjaypesu/lsmdb/internal/merge"
	"github.com/dhananjaypesu/lsmdb/internal/sstable"
	"github.com/dhananjaypesu/lsmdb/internal/version"
)

// targetFileSize bounds an output table so a later compaction touching one key
// range does not have to rewrite an enormous file.
const targetFileSize = 4 << 20

// backgroundLoop performs flushes and compactions off the write path. Doing
// this work in one goroutine is what keeps it simple: flushes and compactions
// both rewrite the level structure and never race each other.
func (db *DB) backgroundLoop() {
	defer db.wg.Done()
	for {
		select {
		case <-db.closeCh:
			return
		case <-db.compactCh:
		}
		db.drainWork()
	}
}

func (db *DB) drainWork() {
	for {
		did, err := db.compactOnce()
		if err != nil {
			db.setBackgroundError(err)
			return
		}
		if !did {
			return
		}
	}
}

// compactOnce performs at most one unit of background work.
func (db *DB) compactOnce() (bool, error) {
	db.mu.RLock()
	pending := len(db.imm)
	auto := !db.opts.DisableAutoCompaction
	db.mu.RUnlock()

	// Flushing takes priority: a frozen memtable holds memory and pins a log
	// segment, and nothing below can proceed until it lands on disk.
	if pending > 0 {
		return true, db.flushOldestMemtable()
	}
	if !auto {
		return false, nil
	}
	return db.maybeCompactLevel()
}

// flushOldestMemtable writes the oldest frozen memtable out as a level-0 table.
func (db *DB) flushOldestMemtable() error {
	db.workMu.Lock()
	defer db.workMu.Unlock()

	db.mu.RLock()
	if len(db.imm) == 0 {
		db.mu.RUnlock()
		return nil
	}
	m := db.imm[0]
	db.mu.RUnlock()

	if m.Empty() {
		db.mu.Lock()
		db.imm = db.imm[1:]
		db.mu.Unlock()
		db.removeStaleLogs()
		return nil
	}

	fileNum := db.allocFileNum()
	w, err := sstable.NewWriter(version.TablePath(db.dir, fileNum))
	if err != nil {
		return err
	}

	it := m.NewIter()
	for ok := it.First(); ok; ok = it.Next() {
		if err := w.Add(it.Key(), it.Value()); err != nil {
			it.Close()
			w.Abandon()
			return err
		}
	}
	it.Close()

	meta, err := w.Finish()
	if err != nil {
		return err
	}
	db.tableBytes.Add(meta.Size)

	db.mu.Lock()
	next := db.current.Clone()
	next.Levels[0] = append(next.Levels[0], version.Table{
		FileNum: fileNum, Size: meta.Size,
		Smallest: meta.Smallest, Largest: meta.Largest, Entries: meta.Entries,
	})
	next.SortLevel(0)
	db.current = next
	db.imm = db.imm[1:]
	db.mu.Unlock()

	if err := db.saveManifest(); err != nil {
		return err
	}
	// Only now is the data on disk, so the log segments behind it are dead.
	db.removeStaleLogs()
	return nil
}

func (db *DB) allocFileNum() uint64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	n := db.nextNum
	db.nextNum++
	return n
}

// removeStaleLogs deletes log segments older than the oldest memtable still
// holding unflushed data. A segment may only go once its records are in a
// table, or a crash would lose them.
func (db *DB) removeStaleLogs() {
	db.mu.RLock()
	threshold := db.mem.LogNum()
	for _, m := range db.imm {
		if m.LogNum() < threshold {
			threshold = m.LogNum()
		}
	}
	db.mu.RUnlock()

	entries, err := os.ReadDir(db.dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".log") {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSuffix(name, ".log"), 10, 64)
		if err != nil || n >= threshold {
			continue
		}
		os.Remove(filepath.Join(db.dir, name))
	}
}

// compaction describes one merge job.
type compaction struct {
	level    int // the level being compacted from
	inputs   []version.Table
	overlaps []version.Table // tables at level+1 whose ranges intersect
}

// maybeCompactLevel picks and runs one compaction, if any level needs it.
func (db *DB) maybeCompactLevel() (bool, error) {
	db.workMu.Lock()
	defer db.workMu.Unlock()

	c, ok := db.pickCompaction()
	if !ok {
		return false, nil
	}
	return true, db.runCompaction(c)
}

// pickCompaction chooses what to compact next.
//
// Level 0 comes first: its tables overlap, so every one of them is consulted
// on every read that misses higher up, and letting them pile up degrades reads
// directly. Below that, a level is compacted when it exceeds its size budget,
// which keeps the level count — and therefore read amplification — bounded.
func (db *DB) pickCompaction() (compaction, bool) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	cur := db.current

	if len(cur.Levels[0]) >= version.L0Trigger {
		inputs := append([]version.Table(nil), cur.Levels[0]...)
		smallest, largest := rangeOf(inputs)
		return compaction{
			level:    0,
			inputs:   inputs,
			overlaps: cur.Overlapping(1, smallest, largest),
		}, true
	}

	for level := 1; level < version.NumLevels-1; level++ {
		if cur.LevelSize(level) <= version.LevelBudget(level) {
			continue
		}
		if len(cur.Levels[level]) == 0 {
			continue
		}
		// One table at a time keeps each compaction bounded in size and gives
		// other work a chance to run in between.
		input := cur.Levels[level][0]
		smallest, largest := rangeOf([]version.Table{input})
		return compaction{
			level:    level,
			inputs:   []version.Table{input},
			overlaps: cur.Overlapping(level+1, smallest, largest),
		}, true
	}
	return compaction{}, false
}

// rangeOf returns the user-key span covered by a set of tables.
func rangeOf(tables []version.Table) (smallest, largest []byte) {
	for i, t := range tables {
		s, l := keys.UserKey(t.Smallest), keys.UserKey(t.Largest)
		if i == 0 {
			smallest, largest = s, l
			continue
		}
		if keys.CompareUser(s, smallest) < 0 {
			smallest = s
		}
		if keys.CompareUser(l, largest) > 0 {
			largest = l
		}
	}
	return smallest, largest
}

// runCompaction merges the inputs into level+1 and retires the old files.
func (db *DB) runCompaction(c compaction) error {
	outputLevel := c.level + 1

	// Order sources newest first so the merge resolves an exact tie in favour
	// of the more recent copy.
	var sources []version.Table
	for i := len(c.inputs) - 1; i >= 0; i-- {
		sources = append(sources, c.inputs[i])
	}
	sources = append(sources, c.overlaps...)

	var iters []iter.Iterator
	var acquired []uint64
	release := func() {
		for _, n := range acquired {
			db.cache.release(n)
		}
	}
	for _, t := range sources {
		r, err := db.cache.acquire(t.FileNum)
		if err != nil {
			release()
			return err
		}
		acquired = append(acquired, t.FileNum)
		iters = append(iters, r.NewIter())
	}

	merged := merge.New(iters...)
	bottom := db.isBottomLevel(outputLevel)
	oldest := db.oldestSnapshot()

	produced, err := db.writeCompactionOutput(merged, bottom, oldest)
	merged.Close()
	release()
	if err != nil {
		for _, t := range produced {
			os.Remove(version.TablePath(db.dir, t.FileNum))
		}
		return err
	}

	// Install the new level structure.
	db.mu.Lock()
	next := db.current.Clone()
	next.Levels[c.level] = removeTables(next.Levels[c.level], c.inputs)
	next.Levels[outputLevel] = removeTables(next.Levels[outputLevel], c.overlaps)
	next.Levels[outputLevel] = append(next.Levels[outputLevel], produced...)
	next.SortLevel(c.level)
	next.SortLevel(outputLevel)
	db.current = next
	db.mu.Unlock()

	if err := db.saveManifest(); err != nil {
		return err
	}

	// The manifest no longer references the inputs, so they can go. Readers
	// still using them keep working until they let go.
	for _, t := range append(append([]version.Table(nil), c.inputs...), c.overlaps...) {
		if err := db.cache.markObsolete(t.FileNum); err != nil {
			return err
		}
	}
	return nil
}

// writeCompactionOutput drains the merged stream into new tables, discarding
// versions nothing can observe any more.
func (db *DB) writeCompactionOutput(it iter.Iterator, bottomLevel bool, oldestSnapshot uint64) ([]version.Table, error) {
	var (
		produced []version.Table
		w        *sstable.Writer
		fileNum  uint64
		written  int64

		lastUser     []byte
		keptOldest   bool // a version at or below the oldest snapshot was kept
		haveLastUser bool
	)

	openWriter := func() error {
		fileNum = db.allocFileNum()
		var err error
		w, err = sstable.NewWriter(version.TablePath(db.dir, fileNum))
		written = 0
		return err
	}
	closeWriter := func() error {
		if w == nil {
			return nil
		}
		meta, err := w.Finish()
		if err != nil {
			return err
		}
		db.tableBytes.Add(meta.Size)
		produced = append(produced, version.Table{
			FileNum: fileNum, Size: meta.Size,
			Smallest: meta.Smallest, Largest: meta.Largest, Entries: meta.Entries,
		})
		w = nil
		return nil
	}

	for ok := it.First(); ok; ok = it.Next() {
		ikey, value := it.Key(), it.Value()
		user := keys.UserKey(ikey)
		seq := keys.Sequence(ikey)

		if !haveLastUser || !bytes.Equal(user, lastUser) {
			lastUser = append(lastUser[:0], user...)
			haveLastUser = true
			keptOldest = false
		}

		drop := false
		if seq <= oldestSnapshot {
			if keptOldest {
				// An older version of a key nothing can see past the newest
				// one at or below the oldest snapshot. This is where the space
				// from repeated overwrites is actually reclaimed.
				drop = true
			} else {
				keptOldest = true
				// A tombstone at the bottom level has nothing left to shadow,
				// so it can finally be discarded rather than carried forever.
				if bottomLevel && keys.GetKind(ikey) == keys.KindDelete {
					drop = true
				}
			}
		}
		if drop {
			continue
		}

		if w == nil {
			if err := openWriter(); err != nil {
				return produced, err
			}
		}
		if err := w.Add(ikey, value); err != nil {
			w.Abandon()
			return produced, err
		}
		written += int64(len(ikey) + len(value))

		// Split on a user-key boundary so all versions of one key stay in the
		// same table, which keeps a point read to a single file per level.
		if written >= targetFileSize {
			peekOK := it.Next()
			if !peekOK || !bytes.Equal(keys.UserKey(it.Key()), user) {
				if err := closeWriter(); err != nil {
					return produced, err
				}
			}
			if !peekOK {
				break
			}
			// Re-handle the record we just stepped onto.
			ikey, value = it.Key(), it.Value()
			user = keys.UserKey(ikey)
			if !bytes.Equal(user, lastUser) {
				lastUser = append(lastUser[:0], user...)
				keptOldest = false
			}
			if w == nil {
				if err := openWriter(); err != nil {
					return produced, err
				}
			}
			if err := w.Add(ikey, value); err != nil {
				w.Abandon()
				return produced, err
			}
			written += int64(len(ikey) + len(value))
		}
	}
	if err := it.Err(); err != nil {
		if w != nil {
			w.Abandon()
		}
		return produced, err
	}
	if err := closeWriter(); err != nil {
		return produced, err
	}
	return produced, nil
}

// isBottomLevel reports whether any data exists below the given level.
func (db *DB) isBottomLevel(level int) bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	for l := level + 1; l < version.NumLevels; l++ {
		if len(db.current.Levels[l]) > 0 {
			return false
		}
	}
	return true
}

func removeTables(level []version.Table, remove []version.Table) []version.Table {
	if len(remove) == 0 {
		return level
	}
	drop := make(map[uint64]bool, len(remove))
	for _, t := range remove {
		drop[t.FileNum] = true
	}
	out := level[:0:0]
	for _, t := range level {
		if !drop[t.FileNum] {
			out = append(out, t)
		}
	}
	return out
}

// Flush freezes the active memtable and waits for every pending flush to land
// on disk. Tests and the benchmark tool use it to reach a known state.
func (db *DB) Flush() error {
	db.writeMu.Lock()
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		db.writeMu.Unlock()
		return ErrClosed
	}
	if !db.mem.Empty() {
		if err := db.rotateLocked(); err != nil {
			db.mu.Unlock()
			db.writeMu.Unlock()
			return err
		}
	}
	db.mu.Unlock()
	db.writeMu.Unlock()

	for {
		db.mu.RLock()
		pending := len(db.imm)
		db.mu.RUnlock()
		if pending == 0 {
			break
		}
		if err := db.flushOldestMemtable(); err != nil {
			return err
		}
	}
	return db.checkBackgroundError()
}

// Compact runs compaction until no level needs it. Used by tests and benchmarks
// to observe steady-state shape rather than a transient one.
func (db *DB) Compact() error {
	if err := db.Flush(); err != nil {
		return err
	}
	for {
		did, err := db.maybeCompactLevel()
		if err != nil {
			return err
		}
		if !did {
			return nil
		}
	}
}
