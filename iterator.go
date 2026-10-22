package lsmdb

import (
	"bytes"

	"github.com/dhananjaypesu/lsmdb/internal/iter"
	"github.com/dhananjaypesu/lsmdb/internal/keys"
	"github.com/dhananjaypesu/lsmdb/internal/memtable"
	"github.com/dhananjaypesu/lsmdb/internal/merge"
	"github.com/dhananjaypesu/lsmdb/internal/version"
)

// Iterator is a forward cursor over user keys at a fixed point in time.
//
// The merge underneath yields every stored version of every key; this layer
// reduces that to the one answer a caller wants — the newest version visible
// at the snapshot — and hides keys whose newest visible version is a tombstone.
type Iterator struct {
	db       *DB
	m        *merge.Iterator
	seq      uint64
	acquired []uint64

	lastKey []byte // the user key most recently resolved
	hasLast bool
	key     []byte
	value   []byte
	valid   bool
	err     error
}

// NewIter returns an iterator over the current state.
func (db *DB) NewIter() (*Iterator, error) {
	db.mu.RLock()
	seq := db.lastSeq
	db.mu.RUnlock()
	return db.newIterAt(seq)
}

// NewIter returns an iterator over the snapshot's state.
func (s *Snapshot) NewIter() (*Iterator, error) { return s.db.newIterAt(s.seq) }

func (db *DB) newIterAt(seq uint64) (*Iterator, error) {
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return nil, ErrClosed
	}
	mem := db.mem
	imm := append([]*memtable.Memtable(nil), db.imm...)
	cur := db.pinCurrentLocked()
	db.mu.RUnlock()
	// The pin only has to last until every table below is acquired: from then
	// on the table cache's reference counts keep the files readable.
	defer db.unpin(cur)

	// Newest source first; the merge relies on that ordering to break ties.
	sources := []iter.Iterator{mem.NewIter()}
	for i := len(imm) - 1; i >= 0; i-- {
		sources = append(sources, imm[i].NewIter())
	}

	it := &Iterator{db: db, seq: seq}

	addTable := func(t version.Table) error {
		r, err := db.cache.acquire(t.FileNum)
		if err != nil {
			return err
		}
		it.acquired = append(it.acquired, t.FileNum)
		sources = append(sources, r.NewIter())
		return nil
	}

	l0 := cur.Levels[0]
	for i := len(l0) - 1; i >= 0; i-- {
		if err := addTable(l0[i]); err != nil {
			it.releaseTables()
			return nil, err
		}
	}
	for level := 1; level < version.NumLevels; level++ {
		for _, t := range cur.Levels[level] {
			if err := addTable(t); err != nil {
				it.releaseTables()
				return nil, err
			}
		}
	}

	it.m = merge.New(sources...)
	return it, nil
}

func (it *Iterator) releaseTables() {
	for _, n := range it.acquired {
		it.db.cache.release(n)
	}
	it.acquired = nil
}

// First positions at the smallest visible key.
func (it *Iterator) First() bool {
	it.hasLast = false
	if !it.m.First() {
		it.valid = false
		it.err = it.m.Err()
		return false
	}
	return it.resolve()
}

// Seek positions at the first visible key >= target.
func (it *Iterator) Seek(target []byte) bool {
	it.hasLast = false
	if !it.m.Seek(keys.SeekKey(target, keys.MaxSequence)) {
		it.valid = false
		it.err = it.m.Err()
		return false
	}
	return it.resolve()
}

// Next advances to the next visible key.
func (it *Iterator) Next() bool {
	if !it.valid {
		return false
	}
	return it.resolve()
}

// resolve walks the merged stream until it lands on a key to surface.
func (it *Iterator) resolve() bool {
	for {
		if it.m.Key() == nil {
			it.valid = false
			it.err = it.m.Err()
			return false
		}
		ikey := it.m.Key()
		user := keys.UserKey(ikey)

		// Versions newer than the snapshot are invisible, and — importantly —
		// they do not shadow older ones, so the key is not marked as resolved.
		if keys.Sequence(ikey) > it.seq {
			if !it.m.Next() {
				it.valid = false
				it.err = it.m.Err()
				return false
			}
			continue
		}

		// Any further version of a key already resolved is older and hidden.
		if it.hasLast && bytes.Equal(user, it.lastKey) {
			if !it.m.Next() {
				it.valid = false
				it.err = it.m.Err()
				return false
			}
			continue
		}

		it.lastKey = append(it.lastKey[:0], user...)
		it.hasLast = true

		if keys.GetKind(ikey) == keys.KindDelete {
			// Deleted: skip the key entirely, but it is now resolved, so its
			// older versions will be skipped by the check above.
			if !it.m.Next() {
				it.valid = false
				it.err = it.m.Err()
				return false
			}
			continue
		}

		it.key = append(it.key[:0], user...)
		it.value = append(it.value[:0], it.m.Value()...)
		it.valid = true

		// Pre-advance so the next call starts past this record.
		if !it.m.Next() {
			it.err = it.m.Err()
		}
		return true
	}
}

// Key returns the current user key. The slice is reused across steps; copy it
// to retain it.
func (it *Iterator) Key() []byte {
	if !it.valid {
		return nil
	}
	return it.key
}

// Value returns the current value. The slice is reused across steps.
func (it *Iterator) Value() []byte {
	if !it.valid {
		return nil
	}
	return it.value
}

func (it *Iterator) Err() error { return it.err }

// Close releases the tables the iterator was holding open, which is what
// finally lets compaction reclaim any files it retired underneath.
func (it *Iterator) Close() error {
	err := it.m.Close()
	it.releaseTables()
	it.valid = false
	return err
}
