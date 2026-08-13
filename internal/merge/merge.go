// Package merge combines several sorted cursors into one.
//
// An LSM tree stores one key's versions across many places at once: the
// memtable, the tables just flushed to level 0, and older tables further down.
// Every read and every compaction therefore has to walk those sources as if
// they were a single sorted stream. That merge is this package.
package merge

import (
	"container/heap"

	"github.com/dhananjaypesu/lsmdb/internal/iter"
	"github.com/dhananjaypesu/lsmdb/internal/keys"
)

type child struct {
	it  iter.Iterator
	idx int // position in the source list; lower means newer
}

type minHeap []*child

func (h minHeap) Len() int { return len(h) }

func (h minHeap) Less(i, j int) bool {
	if c := keys.Compare(h[i].it.Key(), h[j].it.Key()); c != 0 {
		return c < 0
	}
	// Identical internal keys can only appear if the same record reached two
	// sources. Preferring the lower index keeps the newer source authoritative.
	return h[i].idx < h[j].idx
}

func (h minHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *minHeap) Push(x any) { *h = append(*h, x.(*child)) }

func (h *minHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// Iterator merges children into one ascending stream. Sources must be listed
// newest first, which is what makes the ordering deterministic when two
// sources hold the very same record.
type Iterator struct {
	children []iter.Iterator
	h        minHeap
	cur      *child
	err      error
}

// New builds a merging iterator. It takes ownership of the children: closing
// the merge closes them all.
func New(children ...iter.Iterator) *Iterator {
	return &Iterator{children: children}
}

// rebuild fills the heap from whichever children are positioned.
func (m *Iterator) rebuild(position func(iter.Iterator) bool) bool {
	m.h = m.h[:0]
	m.cur = nil
	for i, c := range m.children {
		if position(c) {
			m.h = append(m.h, &child{it: c, idx: i})
		} else if err := c.Err(); err != nil {
			m.err = err
			return false
		}
	}
	heap.Init(&m.h)
	return m.pop()
}

func (m *Iterator) pop() bool {
	if m.err != nil || m.h.Len() == 0 {
		m.cur = nil
		return false
	}
	m.cur = m.h[0]
	return true
}

func (m *Iterator) First() bool {
	return m.rebuild(func(it iter.Iterator) bool { return it.First() })
}

func (m *Iterator) Seek(target []byte) bool {
	return m.rebuild(func(it iter.Iterator) bool { return it.Seek(target) })
}

func (m *Iterator) Next() bool {
	if m.cur == nil || m.err != nil {
		return false
	}
	// Advance only the source we just consumed from, then let the heap decide
	// who is smallest now. Each step costs one comparison per heap level
	// rather than a scan of every source.
	if m.cur.it.Next() {
		heap.Fix(&m.h, 0)
	} else {
		if err := m.cur.it.Err(); err != nil {
			m.err = err
			m.cur = nil
			return false
		}
		heap.Pop(&m.h)
	}
	return m.pop()
}

func (m *Iterator) Key() []byte {
	if m.cur == nil {
		return nil
	}
	return m.cur.it.Key()
}

func (m *Iterator) Value() []byte {
	if m.cur == nil {
		return nil
	}
	return m.cur.it.Value()
}

func (m *Iterator) Err() error { return m.err }

func (m *Iterator) Close() error {
	var firstErr error
	for _, c := range m.children {
		if err := c.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

var _ iter.Iterator = (*Iterator)(nil)
