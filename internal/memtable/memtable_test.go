package memtable

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"

	"github.com/dhananjaypesu/lsmdb/internal/keys"
)

func TestGetReturnsNewestVisibleVersion(t *testing.T) {
	m := New(1)
	m.Add(1, keys.KindSet, []byte("k"), []byte("v1"))
	m.Add(5, keys.KindSet, []byte("k"), []byte("v5"))
	m.Add(3, keys.KindSet, []byte("k"), []byte("v3"))

	// A read at a snapshot must see the newest version at or below it, never
	// a newer one — that is the whole point of the sequence number.
	cases := []struct {
		snapshot uint64
		want     string
	}{
		{10, "v5"},
		{5, "v5"},
		{4, "v3"},
		{3, "v3"},
		{2, "v1"},
		{1, "v1"},
	}
	for _, tc := range cases {
		got, deleted, found := m.Get([]byte("k"), tc.snapshot)
		if !found || deleted || string(got) != tc.want {
			t.Fatalf("at snapshot %d got (%q, deleted=%v, found=%v), want %q",
				tc.snapshot, got, deleted, found, tc.want)
		}
	}

	// Below every write, the key does not exist yet.
	if _, _, found := m.Get([]byte("k"), 0); found {
		t.Fatal("key was visible at a snapshot older than its first write")
	}
}

func TestTombstoneStopsTheSearch(t *testing.T) {
	m := New(1)
	m.Add(1, keys.KindSet, []byte("k"), []byte("v"))
	m.Add(2, keys.KindDelete, []byte("k"), nil)

	// found=true with deleted=true is the important distinction: it tells the
	// caller "this key is deleted, stop looking" rather than "not here, keep
	// looking" — which would otherwise resurrect an older value from disk.
	_, deleted, found := m.Get([]byte("k"), 5)
	if !found || !deleted {
		t.Fatalf("after delete got (deleted=%v, found=%v), want both true", deleted, found)
	}

	// Reading before the delete still sees the value.
	got, deleted, found := m.Get([]byte("k"), 1)
	if !found || deleted || string(got) != "v" {
		t.Fatalf("at snapshot 1 got (%q, deleted=%v, found=%v), want v", got, deleted, found)
	}
}

func TestMissingKey(t *testing.T) {
	m := New(1)
	m.Add(1, keys.KindSet, []byte("a"), []byte("1"))
	m.Add(1, keys.KindSet, []byte("c"), []byte("3"))
	if _, _, found := m.Get([]byte("b"), 10); found {
		t.Fatal("found a key that was never written")
	}
}

func TestIterationIsSorted(t *testing.T) {
	m := New(1)
	words := []string{"pear", "apple", "fig", "banana", "cherry", "date"}
	for i, w := range words {
		m.Add(uint64(i+1), keys.KindSet, []byte(w), []byte(w))
	}

	it := m.NewIter()
	defer it.Close()

	var got []string
	for ok := it.First(); ok; ok = it.Next() {
		got = append(got, string(keys.UserKey(it.Key())))
	}
	want := append([]string(nil), words...)
	sort.Strings(want)

	if len(got) != len(want) {
		t.Fatalf("iterated %d records, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("iteration order = %v, want %v", got, want)
		}
	}
}

func TestVersionsOfOneKeyIterateNewestFirst(t *testing.T) {
	m := New(1)
	m.Add(1, keys.KindSet, []byte("k"), []byte("old"))
	m.Add(9, keys.KindSet, []byte("k"), []byte("new"))
	m.Add(5, keys.KindSet, []byte("k"), []byte("mid"))

	it := m.NewIter()
	defer it.Close()

	var seqs []uint64
	for ok := it.First(); ok; ok = it.Next() {
		seqs = append(seqs, keys.Sequence(it.Key()))
	}
	// Descending sequence order is what lets a reader stop at the first
	// visible version instead of scanning the whole run.
	want := []uint64{9, 5, 1}
	for i := range want {
		if seqs[i] != want[i] {
			t.Fatalf("sequence order = %v, want %v", seqs, want)
		}
	}
}

func TestConcurrentReadsDuringWrites(t *testing.T) {
	m := New(1)
	const n = 2000

	// One writer, many readers, no reader-side lock — the property the skip
	// list is built for. Under -race this is where an unsafe publish shows up.
	var wg sync.WaitGroup
	done := make(chan struct{})

	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				k := fmt.Sprintf("key%05d", rand.Intn(n))
				if v, _, found := m.Get([]byte(k), keys.MaxSequence); found {
					// Any record we observe must be complete and correct.
					if string(v) != "val-"+k {
						panic("reader observed a torn record: " + string(v))
					}
				}
			}
		}()
	}

	for i := 0; i < n; i++ {
		k := fmt.Sprintf("key%05d", i)
		m.Add(uint64(i+1), keys.KindSet, []byte(k), []byte("val-"+k))
	}
	close(done)
	wg.Wait()

	if got := m.Entries(); got != n {
		t.Fatalf("entries = %d, want %d", got, n)
	}
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("key%05d", i)
		if v, _, found := m.Get([]byte(k), keys.MaxSequence); !found || string(v) != "val-"+k {
			t.Fatalf("key %s = %q (found=%v) after concurrent access", k, v, found)
		}
	}
}

func TestApproxSizeGrows(t *testing.T) {
	m := New(1)
	if m.ApproxSize() != 0 || !m.Empty() {
		t.Fatal("fresh memtable is not empty")
	}
	m.Add(1, keys.KindSet, []byte("k"), []byte("v"))
	if m.ApproxSize() == 0 || m.Empty() {
		t.Fatal("size did not grow after a write")
	}
}
