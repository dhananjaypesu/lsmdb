package memtable

import (
	"time"

	"github.com/dhananjaypesu/lsmdb/internal/iter"
	"github.com/dhananjaypesu/lsmdb/internal/keys"
)

// Memtable buffers recent writes in sorted order before they are flushed to an
// on-disk table. Writes go here and to the write-ahead log; the log is what
// makes them survive a crash, the memtable is what makes them readable.
type Memtable struct {
	list *skiplist
	// logNum ties this memtable to the write-ahead log segment holding the
	// same records, so recovery knows which log to replay and which to discard.
	logNum uint64
}

func New(logNum uint64) *Memtable {
	return &Memtable{list: newSkiplist(time.Now().UnixNano()), logNum: logNum}
}

func (m *Memtable) LogNum() uint64 { return m.logNum }

// Add records a version of a key. Callers must serialize Add.
func (m *Memtable) Add(seq uint64, kind keys.Kind, userKey, value []byte) {
	m.list.insert(keys.New(userKey, seq, kind), value)
}

// ApproxSize is the accounting used to decide when to flush.
func (m *Memtable) ApproxSize() int64 { return m.list.memUsage.Load() }

func (m *Memtable) Entries() int64 { return m.list.entries.Load() }

func (m *Memtable) Empty() bool { return m.list.entries.Load() == 0 }

// Get returns the newest version of userKey visible at snapshot seq.
//
// found is false when the memtable holds no version of the key at all, which
// tells the caller to keep looking in older sources. It is true with a nil
// value when the newest visible version is a tombstone — the key is known to
// be deleted, and the search must stop rather than fall through to a stale
// value in a lower level.
func (m *Memtable) Get(userKey []byte, seq uint64) (value []byte, deleted, found bool) {
	n := m.list.seek(keys.SeekKey(userKey, seq))
	if n == nil {
		return nil, false, false
	}
	if keys.CompareUser(keys.UserKey(n.key), userKey) != 0 {
		return nil, false, false
	}
	if keys.GetKind(n.key) == keys.KindDelete {
		return nil, true, true
	}
	return n.val, false, true
}

// NewIter returns a cursor over every record in the memtable.
func (m *Memtable) NewIter() iter.Iterator { return &memIter{list: m.list} }

type memIter struct {
	list *skiplist
	n    *node
}

func (it *memIter) First() bool {
	it.n = it.list.first()
	return it.n != nil
}

func (it *memIter) Seek(target []byte) bool {
	it.n = it.list.seek(target)
	return it.n != nil
}

func (it *memIter) Next() bool {
	if it.n == nil {
		return false
	}
	it.n = it.n.next[0].Load()
	return it.n != nil
}

func (it *memIter) Key() []byte {
	if it.n == nil {
		return nil
	}
	return it.n.key
}

func (it *memIter) Value() []byte {
	if it.n == nil {
		return nil
	}
	return it.n.val
}

func (it *memIter) Err() error   { return nil }
func (it *memIter) Close() error { return nil }

// Assert the iterator satisfies the shared interface at compile time.
var _ iter.Iterator = (*memIter)(nil)
