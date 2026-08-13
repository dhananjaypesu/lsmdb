package lsmdb

import (
	"os"
	"sync"

	"github.com/dhananjaypesu/lsmdb/internal/sstable"
	"github.com/dhananjaypesu/lsmdb/internal/version"
)

// tableCache keeps table readers open and reference counted.
//
// Compaction rewrites data into new files and retires the old ones, but a scan
// started before that may still be reading them. Reference counting is what
// keeps those two safe together: a retired file is unlinked immediately, and
// its reader is closed only once the last reader using it lets go.
type tableCache struct {
	mu      sync.Mutex
	dir     string
	entries map[uint64]*cacheEntry
}

type cacheEntry struct {
	reader   *sstable.Reader
	refs     int
	obsolete bool
}

func newTableCache(dir string) *tableCache {
	return &tableCache{dir: dir, entries: make(map[uint64]*cacheEntry)}
}

// acquire opens (or reuses) a reader and takes a reference on it.
func (tc *tableCache) acquire(fileNum uint64) (*sstable.Reader, error) {
	tc.mu.Lock()
	if e, ok := tc.entries[fileNum]; ok && !e.obsolete {
		e.refs++
		tc.mu.Unlock()
		return e.reader, nil
	}
	tc.mu.Unlock()

	// Open outside the lock: this is a file open plus index and filter reads,
	// and holding the cache lock across it would serialize every reader.
	r, err := sstable.OpenReader(version.TablePath(tc.dir, fileNum))
	if err != nil {
		return nil, err
	}

	tc.mu.Lock()
	defer tc.mu.Unlock()
	if e, ok := tc.entries[fileNum]; ok && !e.obsolete {
		// Another goroutine won the race; keep theirs and discard ours.
		e.refs++
		r.Close()
		return e.reader, nil
	}
	tc.entries[fileNum] = &cacheEntry{reader: r, refs: 1}
	return r, nil
}

// release drops a reference, closing the reader if it is retired and unused.
func (tc *tableCache) release(fileNum uint64) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	e, ok := tc.entries[fileNum]
	if !ok {
		return
	}
	e.refs--
	tc.maybeEvictLocked(fileNum, e)
}

// markObsolete retires a table: the file is unlinked now, and the reader is
// closed as soon as nothing is using it.
//
// Unlinking while readers still hold the file open is safe on Unix — the
// directory entry goes away but the open descriptors keep working until the
// last one closes, which is exactly the behaviour needed here.
func (tc *tableCache) markObsolete(fileNum uint64) error {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if e, ok := tc.entries[fileNum]; ok {
		e.obsolete = true
		tc.maybeEvictLocked(fileNum, e)
	}
	err := os.Remove(version.TablePath(tc.dir, fileNum))
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (tc *tableCache) maybeEvictLocked(fileNum uint64, e *cacheEntry) {
	if e.obsolete && e.refs <= 0 {
		e.reader.Close()
		delete(tc.entries, fileNum)
	}
}

// closeAll releases every reader, regardless of reference count. Only valid
// during database shutdown.
func (tc *tableCache) closeAll() {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	for num, e := range tc.entries {
		e.reader.Close()
		delete(tc.entries, num)
	}
}
