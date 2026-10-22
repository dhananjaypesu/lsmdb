package lsmdb

import "github.com/dhananjaypesu/lsmdb/internal/version"

// Version pinning.
//
// A reader takes db.current under db.mu, releases the lock, and only then
// opens the tables it lists. If a compaction installs a new version and
// deletes its input files inside that gap, the reader tries to open a file
// that no longer exists. The table cache's reference counts cannot help:
// they only protect readers that already hold a file open.
//
// So a reader pins the version it is about to read while still holding
// db.mu, and a retired table is not deleted while any pinned version still
// lists it. Pinning is one atomic add, so reads stay lock-free; the slow path
// runs only when a compaction has left tables waiting for readers to finish.

// pinCurrentLocked returns the current version, pinned against table
// deletion. The caller must hold db.mu (read or write): a version can only
// gain pins while it is current, which is what makes the bookkeeping in
// installVersionLocked sufficient. Every pin must be matched by unpin.
func (db *DB) pinCurrentLocked() *version.Version {
	v := db.current
	v.Pin()
	return v
}

// unpin releases a version pinned by pinCurrentLocked. The last reader of a
// superseded version deletes any retired tables that are no longer needed.
func (db *DB) unpin(v *version.Version) {
	if !v.Unpin() || db.pendingCount.Load() == 0 {
		return
	}
	db.pinMu.Lock()
	defer db.pinMu.Unlock()
	if err := db.collectObsoleteLocked(); err != nil {
		db.setBackgroundError(err)
	}
}

// installVersionLocked makes next the current version. The caller must hold
// db.mu for writing. If readers still hold the outgoing version, it is
// remembered so its tables are protected until they let go.
func (db *DB) installVersionLocked(next *version.Version) {
	old := db.current
	db.current = next
	if old.Pinned() {
		db.pinMu.Lock()
		db.superseded = append(db.superseded, old)
		db.pinMu.Unlock()
	}
}

// retireTables queues tables a compaction has just removed from the current
// version. They are deleted now if no pinned version lists them, and
// otherwise when the last such version is unpinned. The new version must
// already be installed.
func (db *DB) retireTables(tables []version.Table) error {
	db.pinMu.Lock()
	defer db.pinMu.Unlock()
	for _, t := range tables {
		db.pendingObsolete = append(db.pendingObsolete, t.FileNum)
	}
	db.pendingCount.Store(int64(len(db.pendingObsolete)))
	return db.collectObsoleteLocked()
}

// collectObsoleteLocked deletes every pending table that no pinned superseded
// version lists. The caller must hold db.pinMu.
func (db *DB) collectObsoleteLocked() error {
	if len(db.pendingObsolete) == 0 {
		return nil
	}

	inUse := make(map[uint64]bool)
	live := db.superseded[:0]
	for _, v := range db.superseded {
		// A superseded version can never gain a pin again, so once it
		// reaches zero it can be forgotten for good.
		if !v.Pinned() {
			continue
		}
		live = append(live, v)
		for _, level := range v.Levels {
			for _, t := range level {
				inUse[t.FileNum] = true
			}
		}
	}
	for i := len(live); i < len(db.superseded); i++ {
		db.superseded[i] = nil
	}
	db.superseded = live

	var firstErr error
	keep := db.pendingObsolete[:0]
	for _, num := range db.pendingObsolete {
		if inUse[num] {
			keep = append(keep, num)
			continue
		}
		if err := db.cache.markObsolete(num); err != nil {
			// Leave it queued so a later collection retries the delete.
			keep = append(keep, num)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	db.pendingObsolete = keep
	db.pendingCount.Store(int64(len(keep)))
	return firstErr
}
