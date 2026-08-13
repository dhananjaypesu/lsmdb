package merge

import (
	"testing"

	"github.com/dhananjaypesu/lsmdb/internal/iter"
	"github.com/dhananjaypesu/lsmdb/internal/keys"
)

// sliceIter is a fixed, pre-sorted source for exercising the merge.
type sliceIter struct {
	entries []entry
	pos     int
	closed  bool
}

type entry struct {
	key []byte
	val string
}

func src(pairs ...any) *sliceIter {
	s := &sliceIter{pos: -1}
	for i := 0; i < len(pairs); i += 3 {
		s.entries = append(s.entries, entry{
			key: keys.New([]byte(pairs[i].(string)), uint64(pairs[i+1].(int)), keys.KindSet),
			val: pairs[i+2].(string),
		})
	}
	return s
}

func (s *sliceIter) First() bool {
	s.pos = 0
	return s.pos < len(s.entries)
}

func (s *sliceIter) Seek(target []byte) bool {
	for i, e := range s.entries {
		if keys.Compare(e.key, target) >= 0 {
			s.pos = i
			return true
		}
	}
	s.pos = len(s.entries)
	return false
}

func (s *sliceIter) Next() bool {
	s.pos++
	return s.pos < len(s.entries)
}

func (s *sliceIter) Key() []byte {
	if s.pos < 0 || s.pos >= len(s.entries) {
		return nil
	}
	return s.entries[s.pos].key
}

func (s *sliceIter) Value() []byte {
	if s.pos < 0 || s.pos >= len(s.entries) {
		return nil
	}
	return []byte(s.entries[s.pos].val)
}

func (s *sliceIter) Err() error { return nil }

func (s *sliceIter) Close() error {
	s.closed = true
	return nil
}

func collect(t *testing.T, m *Iterator) []string {
	t.Helper()
	var out []string
	for ok := m.First(); ok; ok = m.Next() {
		out = append(out, string(keys.UserKey(m.Key()))+"="+string(m.Value()))
	}
	if err := m.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestMergeProducesGloballySortedStream(t *testing.T) {
	a := src("apple", 3, "A", "cherry", 3, "A")
	b := src("banana", 2, "B", "date", 2, "B")
	c := src("apricot", 1, "C")

	m := New(a, b, c)
	defer m.Close()

	got := collect(t, m)
	want := []string{"apple=A", "apricot=C", "banana=B", "cherry=A", "date=B"}
	if len(got) != len(want) {
		t.Fatalf("merged %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("merged %v, want %v", got, want)
		}
	}
}

func TestVersionsOfOneKeyComeOutNewestFirst(t *testing.T) {
	// The same key in three sources at different sequence numbers. Ordering
	// by sequence descending is what lets a reader take the first hit and stop.
	newest := src("k", 9, "new")
	middle := src("k", 5, "mid")
	oldest := src("k", 1, "old")

	m := New(newest, middle, oldest)
	defer m.Close()

	got := collect(t, m)
	want := []string{"k=new", "k=mid", "k=old"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("merged %v, want %v", got, want)
		}
	}
}

func TestEmptyAndSingleSources(t *testing.T) {
	m := New(src(), src("only", 1, "V"), src())
	defer m.Close()
	got := collect(t, m)
	if len(got) != 1 || got[0] != "only=V" {
		t.Fatalf("merged %v, want [only=V]", got)
	}

	empty := New(src(), src())
	defer empty.Close()
	if got := collect(t, empty); len(got) != 0 {
		t.Fatalf("merging empty sources produced %v", got)
	}
}

func TestSeekPositionsAllSources(t *testing.T) {
	a := src("a", 1, "A", "e", 1, "A")
	b := src("c", 1, "B", "g", 1, "B")
	m := New(a, b)
	defer m.Close()

	if !m.Seek(keys.SeekKey([]byte("c"), keys.MaxSequence)) {
		t.Fatal("seek found nothing")
	}
	var got []string
	for ok := true; ok; ok = m.Next() {
		got = append(got, string(keys.UserKey(m.Key())))
	}
	want := []string{"c", "e", "g"}
	if len(got) != len(want) {
		t.Fatalf("after seek got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("after seek got %v, want %v", got, want)
		}
	}
}

func TestCloseClosesEveryChild(t *testing.T) {
	a, b := src("a", 1, "A"), src("b", 1, "B")
	m := New(a, b)
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	// Leaking a child would leak an open file descriptor for a real table.
	if !a.closed || !b.closed {
		t.Fatal("Close did not close every child iterator")
	}
}

var _ iter.Iterator = (*sliceIter)(nil)
