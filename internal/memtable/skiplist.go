// Package memtable holds the engine's in-memory write buffer.
package memtable

import (
	"math/rand"
	"sync/atomic"

	"github.com/dhananjaypesu/lsmdb/internal/keys"
)

const (
	maxHeight = 12
	// branching controls the height distribution: a node gets an extra level
	// with probability 1/branching, giving ~log_4(n) expected search cost.
	branching = 4
)

// node is a skip-list entry. The forward pointers are atomic because readers
// traverse the list without a lock while a writer is inserting.
type node struct {
	key  []byte // internal key
	val  []byte
	next []atomic.Pointer[node]
}

func newNode(key, val []byte, height int) *node {
	return &node{key: key, val: val, next: make([]atomic.Pointer[node], height)}
}

// skiplist is an ordered map from internal key to value.
//
// It supports one writer concurrent with any number of readers, without
// readers taking a lock. That works because a node is fully initialized before
// any pointer to it is published, and pointers are published with atomic
// stores from the bottom level up: a reader that observes a node at some level
// is guaranteed to see a complete node, and one that does not observe it yet
// simply finds it at a lower level or misses a record that was not yet
// committed — never a torn one.
type skiplist struct {
	head   *node
	height atomic.Int32
	rnd    *rand.Rand // writer-only; the single-writer discipline makes this safe

	memUsage atomic.Int64
	entries  atomic.Int64
}

func newSkiplist(seed int64) *skiplist {
	s := &skiplist{
		head: newNode(nil, nil, maxHeight),
		rnd:  rand.New(rand.NewSource(seed)),
	}
	s.height.Store(1)
	return s
}

func (s *skiplist) randomHeight() int {
	h := 1
	for h < maxHeight && s.rnd.Intn(branching) == 0 {
		h++
	}
	return h
}

// findGreaterOrEqual returns the first node whose key is >= target. When prev
// is non-nil it is filled with the last node examined at each level, which is
// exactly the set of predecessors an insert needs to splice between.
func (s *skiplist) findGreaterOrEqual(target []byte, prev []*node) *node {
	x := s.head
	level := int(s.height.Load()) - 1
	for {
		next := x.next[level].Load()
		if next != nil && keys.Compare(next.key, target) < 0 {
			x = next // still before the target on this level
			continue
		}
		if prev != nil {
			prev[level] = x
		}
		if level == 0 {
			return next
		}
		level--
	}
}

// insert adds a record. Only one goroutine may call insert at a time.
func (s *skiplist) insert(key, val []byte) {
	var prev [maxHeight]*node
	s.findGreaterOrEqual(key, prev[:])

	height := s.randomHeight()
	if cur := int(s.height.Load()); height > cur {
		// New levels have no predecessor yet, so they start at the head.
		for i := cur; i < height; i++ {
			prev[i] = s.head
		}
		s.height.Store(int32(height))
	}

	n := newNode(key, val, height)
	// Publish bottom-up. Level 0 is the authoritative list, so once it is
	// linked the record is visible; the upper levels only accelerate search.
	for i := 0; i < height; i++ {
		n.next[i].Store(prev[i].next[i].Load())
		prev[i].next[i].Store(n)
	}

	s.memUsage.Add(int64(len(key) + len(val) + 48)) // 48 ≈ node overhead
	s.entries.Add(1)
}

func (s *skiplist) first() *node { return s.head.next[0].Load() }

func (s *skiplist) seek(target []byte) *node { return s.findGreaterOrEqual(target, nil) }
