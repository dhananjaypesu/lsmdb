package sstable

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/dhananjaypesu/lsmdb/internal/keys"
)

// buildTable writes n keys "key%06d" with value "val%06d" at ascending seqs.
func buildTable(t *testing.T, n int) (string, Meta) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "000001.sst")
	w, err := NewWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		ik := keys.New([]byte(fmt.Sprintf("key%06d", i)), uint64(i+1), keys.KindSet)
		if err := w.Add(ik, []byte(fmt.Sprintf("val%06d", i))); err != nil {
			t.Fatal(err)
		}
	}
	meta, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return path, meta
}

func TestRoundTripAcrossManyBlocks(t *testing.T) {
	const n = 5000 // comfortably more than one 4 KiB block
	path, meta := buildTable(t, n)

	if meta.Entries != n {
		t.Fatalf("meta.Entries = %d, want %d", meta.Entries, n)
	}
	if string(keys.UserKey(meta.Smallest)) != "key000000" {
		t.Fatalf("smallest = %q", keys.UserKey(meta.Smallest))
	}
	if string(keys.UserKey(meta.Largest)) != fmt.Sprintf("key%06d", n-1) {
		t.Fatalf("largest = %q", keys.UserKey(meta.Largest))
	}

	r, err := OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	if len(r.index) < 2 {
		t.Fatalf("expected the table to span multiple blocks, got %d", len(r.index))
	}

	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key%06d", i)
		v, deleted, found, err := r.Get([]byte(key), keys.MaxSequence)
		if err != nil {
			t.Fatal(err)
		}
		if !found || deleted || string(v) != fmt.Sprintf("val%06d", i) {
			t.Fatalf("Get(%s) = (%q, deleted=%v, found=%v)", key, v, deleted, found)
		}
	}
}

func TestBloomFilterRejectsAbsentKeys(t *testing.T) {
	path, _ := buildTable(t, 2000)
	r, err := OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// Absent keys must never be reported present — a false negative would make
	// the engine lose data, which the filter must never do.
	falsePositives := 0
	const probes = 2000
	for i := 0; i < probes; i++ {
		absent := fmt.Sprintf("absent%06d", i)
		if _, _, found, err := r.Get([]byte(absent), keys.MaxSequence); err != nil {
			t.Fatal(err)
		} else if found {
			t.Fatalf("Get(%s) reported a key that was never written", absent)
		}
		if bloomMayContain(r.filter, []byte(absent)) {
			falsePositives++
		}
	}

	// Every key actually written must pass the filter: no false negatives.
	for i := 0; i < 2000; i++ {
		k := fmt.Sprintf("key%06d", i)
		if !bloomMayContain(r.filter, []byte(k)) {
			t.Fatalf("FALSE NEGATIVE: filter rejected %s, which is in the table", k)
		}
	}

	rate := float64(falsePositives) / probes
	t.Logf("bloom false-positive rate: %.2f%% (%d/%d)", rate*100, falsePositives, probes)
	// 10 bits/key with 7 probes targets ~1%; allow slack for a small sample.
	if rate > 0.05 {
		t.Fatalf("false-positive rate %.2f%% is far above the ~1%% design target", rate*100)
	}
}

func TestIterationCoversEveryRecordInOrder(t *testing.T) {
	const n = 3000
	path, _ := buildTable(t, n)
	r, err := OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	it := r.NewIter()
	defer it.Close()

	count := 0
	var prev []byte
	for ok := it.First(); ok; ok = it.Next() {
		if prev != nil && keys.Compare(prev, it.Key()) >= 0 {
			t.Fatalf("iteration went backwards at record %d", count)
		}
		prev = append(prev[:0], it.Key()...)
		want := fmt.Sprintf("key%06d", count)
		if string(keys.UserKey(it.Key())) != want {
			t.Fatalf("record %d = %q, want %q", count, keys.UserKey(it.Key()), want)
		}
		count++
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if count != n {
		t.Fatalf("iterated %d records, want %d", count, n)
	}
}

func TestSeekLandsOnFirstKeyAtOrAfterTarget(t *testing.T) {
	const n = 3000
	path, _ := buildTable(t, n)
	r, err := OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	it := r.NewIter()
	defer it.Close()

	// Seek to keys spread across block boundaries, including ones that fall
	// between two blocks.
	for _, i := range []int{0, 1, 137, 999, 1000, 2999} {
		target := keys.SeekKey([]byte(fmt.Sprintf("key%06d", i)), keys.MaxSequence)
		if !it.Seek(target) {
			t.Fatalf("Seek to key%06d found nothing", i)
		}
		if got := string(keys.UserKey(it.Key())); got != fmt.Sprintf("key%06d", i) {
			t.Fatalf("Seek(key%06d) landed on %q", i, got)
		}
	}

	// Past the end of the table.
	if it.Seek(keys.SeekKey([]byte("zzzzzz"), keys.MaxSequence)) {
		t.Fatal("Seek past the last key returned a record")
	}
}

func TestTombstoneIsReportedAsDeleted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.sst")
	w, _ := NewWriter(path)
	// Newest version first: internal keys sort by sequence descending.
	if err := w.Add(keys.New([]byte("gone"), 9, keys.KindDelete), nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Add(keys.New([]byte("gone"), 4, keys.KindSet), []byte("old")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Finish(); err != nil {
		t.Fatal(err)
	}

	r, err := OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// After the delete, the key reads as deleted...
	_, deleted, found, err := r.Get([]byte("gone"), keys.MaxSequence)
	if err != nil || !found || !deleted {
		t.Fatalf("Get at latest = (deleted=%v, found=%v, err=%v), want deleted", deleted, found, err)
	}
	// ...but a snapshot taken before it still sees the value.
	v, deleted, found, err := r.Get([]byte("gone"), 5)
	if err != nil || !found || deleted || string(v) != "old" {
		t.Fatalf("Get at snapshot 5 = (%q, deleted=%v, found=%v)", v, deleted, found)
	}
}

func TestWriterRejectsOutOfOrderKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.sst")
	w, _ := NewWriter(path)
	defer w.Abandon()

	if err := w.Add(keys.New([]byte("b"), 1, keys.KindSet), []byte("1")); err != nil {
		t.Fatal(err)
	}
	// Out-of-order input would silently break every seek in the table, so the
	// writer refuses it rather than producing an unusable file.
	if err := w.Add(keys.New([]byte("a"), 1, keys.KindSet), []byte("2")); err == nil {
		t.Fatal("writer accepted a descending key")
	}
}

func TestOpenRejectsCorruptFooter(t *testing.T) {
	path, _ := buildTable(t, 100)

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff // scramble the magic
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := OpenReader(path); err == nil {
		t.Fatal("opened a table with a corrupt footer")
	}
}

func TestRandomKeysRoundTrip(t *testing.T) {
	// Fixed-width formatted keys hide bugs that variable-length keys expose,
	// so this uses random lengths and contents.
	rnd := rand.New(rand.NewSource(42))
	set := make(map[string]string)
	var sorted []string
	for i := 0; i < 1500; i++ {
		hex := fmt.Sprintf("%016x", rnd.Int63())
		k := hex[:1+rnd.Intn(len(hex))]
		if _, dup := set[k]; dup {
			continue
		}
		set[k] = fmt.Sprintf("value-%d-%s", i, k)
		sorted = append(sorted, k)
	}
	sort.Strings(sorted)

	path := filepath.Join(t.TempDir(), "rand.sst")
	w, _ := NewWriter(path)
	for i, k := range sorted {
		if err := w.Add(keys.New([]byte(k), uint64(i+1), keys.KindSet), []byte(set[k])); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.Finish(); err != nil {
		t.Fatal(err)
	}

	r, err := OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	for k, want := range set {
		v, _, found, err := r.Get([]byte(k), keys.MaxSequence)
		if err != nil || !found || string(v) != want {
			t.Fatalf("Get(%q) = (%q, found=%v, err=%v), want %q", k, v, found, err, want)
		}
	}
}
