package lsmdb

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/dhananjaypesu/lsmdb/internal/version"
)

// crash abandons the database the way a power loss would: the write-ahead log
// keeps whatever was fsynced, but nothing is flushed and the manifest is not
// updated. Recovery has to reconstruct the rest.
func (db *DB) crash() {
	close(db.closeCh)
	db.wg.Wait()
	db.mu.Lock()
	db.closed = true
	db.logw.Close()
	db.mu.Unlock()
	db.cache.closeAll()
}

func openTestDB(t *testing.T, dir string, memSize int64) *DB {
	t.Helper()
	db, err := Open(dir, Options{MemtableSize: memSize, Sync: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return db
}

func mustGet(t *testing.T, db *DB, key, want string) {
	t.Helper()
	got, err := db.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get(%s): %v", key, err)
	}
	if string(got) != want {
		t.Fatalf("Get(%s) = %q, want %q", key, got, want)
	}
}

func mustMissing(t *testing.T, db *DB, key string) {
	t.Helper()
	_, err := db.Get([]byte(key))
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(%s) = %v, want ErrNotFound", key, err)
	}
}

func TestSetGetDelete(t *testing.T) {
	db := openTestDB(t, t.TempDir(), 1<<20)
	defer db.Close()

	if err := db.Set([]byte("city"), []byte("bengaluru")); err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "city", "bengaluru")

	if err := db.Set([]byte("city"), []byte("mysuru")); err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "city", "mysuru")

	if err := db.Delete([]byte("city")); err != nil {
		t.Fatal(err)
	}
	mustMissing(t, db, "city")
	mustMissing(t, db, "never-written")
}

func TestBatchIsAtomicAndOrdered(t *testing.T) {
	db := openTestDB(t, t.TempDir(), 1<<20)
	defer db.Close()

	b := NewBatch()
	b.Set([]byte("a"), []byte("1"))
	b.Set([]byte("b"), []byte("2"))
	b.Delete([]byte("a"))
	b.Set([]byte("c"), []byte("3"))
	if err := db.Write(b); err != nil {
		t.Fatal(err)
	}

	// Later records in a batch must win over earlier ones for the same key.
	mustMissing(t, db, "a")
	mustGet(t, db, "b", "2")
	mustGet(t, db, "c", "3")
}

func TestDataSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir, 4<<10) // small, so several flushes happen

	const n = 2000
	for i := 0; i < n; i++ {
		if err := db.Set([]byte(fmt.Sprintf("key%05d", i)), []byte(fmt.Sprintf("val%05d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = openTestDB(t, dir, 4<<10)
	defer db.Close()
	for i := 0; i < n; i++ {
		mustGet(t, db, fmt.Sprintf("key%05d", i), fmt.Sprintf("val%05d", i))
	}
}

func TestRecoveryAfterCrash(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir, 4<<10)

	const n = 1500
	for i := 0; i < n; i++ {
		if err := db.Set([]byte(fmt.Sprintf("key%05d", i)), []byte(fmt.Sprintf("val%05d", i))); err != nil {
			t.Fatal(err)
		}
	}
	// Every Set above fsynced its log record before returning, so all of it is
	// durable even though nothing was flushed and no manifest was written.
	db.crash()

	db = openTestDB(t, dir, 4<<10)
	defer db.Close()
	for i := 0; i < n; i++ {
		mustGet(t, db, fmt.Sprintf("key%05d", i), fmt.Sprintf("val%05d", i))
	}
}

func TestDeleteSurvivesFlushAndCompaction(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir, 4<<10)
	defer db.Close()

	if err := db.Set([]byte("doomed"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil { // value now lives in a table
		t.Fatal(err)
	}
	if err := db.Delete([]byte("doomed")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil { // tombstone lands in a newer table
		t.Fatal(err)
	}

	// The tombstone is newer, so it must win over the value beneath it.
	mustMissing(t, db, "doomed")

	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	// Compaction must not resurrect the value by dropping the tombstone while
	// the older record it shadows still exists.
	mustMissing(t, db, "doomed")
}

func TestCompactionDrainsLevelZero(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{MemtableSize: 4 << 10, Sync: false, DisableAutoCompaction: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	for i := 0; i < 4000; i++ {
		if err := db.Set([]byte(fmt.Sprintf("key%05d", i)), []byte(fmt.Sprintf("val%05d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	before := db.Stats()
	if before.TablesPerLevel[0] == 0 {
		t.Fatal("expected level 0 to hold flushed tables")
	}

	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	after := db.Stats()
	if after.TablesPerLevel[0] >= before.TablesPerLevel[0] {
		t.Fatalf("level 0 did not drain: %d tables before, %d after",
			before.TablesPerLevel[0], after.TablesPerLevel[0])
	}
	if after.TablesPerLevel[1] == 0 {
		t.Fatal("compaction produced no level-1 tables")
	}
	// Data must be intact after being rewritten into a new level.
	for i := 0; i < 4000; i++ {
		mustGet(t, db, fmt.Sprintf("key%05d", i), fmt.Sprintf("val%05d", i))
	}
}

func TestSnapshotIsolation(t *testing.T) {
	db := openTestDB(t, t.TempDir(), 4<<10)
	defer db.Close()

	if err := db.Set([]byte("k"), []byte("original")); err != nil {
		t.Fatal(err)
	}
	snap := db.NewSnapshot()
	defer snap.Close()

	if err := db.Set([]byte("k"), []byte("updated")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("gone-later")); err != nil {
		t.Fatal(err)
	}

	// The snapshot is pinned to a moment before the overwrite.
	v, err := snap.Get([]byte("k"))
	if err != nil || string(v) != "original" {
		t.Fatalf("snapshot read = (%q, %v), want original", v, err)
	}
	mustGet(t, db, "k", "updated")

	// Even after flushing and compacting, the snapshot's version must survive.
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	v, err = snap.Get([]byte("k"))
	if err != nil || string(v) != "original" {
		t.Fatalf("after compaction snapshot read = (%q, %v), want original", v, err)
	}
}

func TestIteratorMatchesSortedContents(t *testing.T) {
	db := openTestDB(t, t.TempDir(), 4<<10)
	defer db.Close()

	want := make(map[string]string)
	for i := 0; i < 3000; i++ {
		k := fmt.Sprintf("key%05d", i)
		v := fmt.Sprintf("val%05d", i)
		if err := db.Set([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
		want[k] = v
	}
	// Delete a slice of the keyspace so the iterator has tombstones to skip.
	for i := 0; i < 3000; i += 3 {
		k := fmt.Sprintf("key%05d", i)
		if err := db.Delete([]byte(k)); err != nil {
			t.Fatal(err)
		}
		delete(want, k)
	}

	keys := make([]string, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	it, err := db.NewIter()
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()

	var got []string
	var prev []byte
	for ok := it.First(); ok; ok = it.Next() {
		if prev != nil && bytes.Compare(prev, it.Key()) >= 0 {
			t.Fatalf("iterator went backwards at %q", it.Key())
		}
		prev = append(prev[:0], it.Key()...)
		if string(it.Value()) != want[string(it.Key())] {
			t.Fatalf("iterator value for %q = %q, want %q",
				it.Key(), it.Value(), want[string(it.Key())])
		}
		got = append(got, string(it.Key()))
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(keys) {
		t.Fatalf("iterated %d keys, want %d", len(got), len(keys))
	}
	for i := range got {
		if got[i] != keys[i] {
			t.Fatalf("key %d = %q, want %q", i, got[i], keys[i])
		}
	}
}

func TestIteratorSeek(t *testing.T) {
	db := openTestDB(t, t.TempDir(), 4<<10)
	defer db.Close()

	for i := 0; i < 1000; i++ {
		if err := db.Set([]byte(fmt.Sprintf("key%05d", i*2)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	it, err := db.NewIter()
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()

	// Seeking to an absent key must land on the next key that exists.
	if !it.Seek([]byte("key00101")) {
		t.Fatal("seek found nothing")
	}
	if got := string(it.Key()); got != "key00102" {
		t.Fatalf("Seek(key00101) landed on %q, want key00102", got)
	}
	if it.Seek([]byte("zzz")) {
		t.Fatal("seek past the end returned a key")
	}
}

// TestRandomizedAgainstReferenceModel is the test that matters most.
//
// A storage engine has many moving parts — memtable, log, tables, levels,
// compaction — and a bug in any of them shows up as one wrong answer among
// thousands of correct ones. Rather than guess which case breaks, this drives
// a long random workload against a plain Go map and requires the two to agree
// exactly, with a memtable small enough that flushes and compactions run
// constantly underneath.
func TestRandomizedAgainstReferenceModel(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{MemtableSize: 16 << 10, Sync: false})
	if err != nil {
		t.Fatal(err)
	}

	model := make(map[string]string)
	rnd := rand.New(rand.NewSource(20260813))

	const ops = 30000
	const keyspace = 1500
	for i := 0; i < ops; i++ {
		key := fmt.Sprintf("key%05d", rnd.Intn(keyspace))
		if rnd.Intn(4) == 0 {
			if err := db.Delete([]byte(key)); err != nil {
				t.Fatalf("op %d: delete: %v", i, err)
			}
			delete(model, key)
		} else {
			val := fmt.Sprintf("value-%d-%s", i, key)
			if err := db.Set([]byte(key), []byte(val)); err != nil {
				t.Fatalf("op %d: set: %v", i, err)
			}
			model[key] = val
		}

		// Spot-check while flushes and compactions are actively running.
		if i%1000 == 0 {
			probe := fmt.Sprintf("key%05d", rnd.Intn(keyspace))
			got, err := db.Get([]byte(probe))
			want, exists := model[probe]
			if exists {
				if err != nil || string(got) != want {
					t.Fatalf("op %d: Get(%s) = (%q, %v), want %q", i, probe, got, err, want)
				}
			} else if !errors.Is(err, ErrNotFound) {
				t.Fatalf("op %d: Get(%s) = (%q, %v), want ErrNotFound", i, probe, got, err)
			}
		}
	}

	verify := func(stage string, db *DB) {
		t.Helper()
		for k, want := range model {
			got, err := db.Get([]byte(k))
			if err != nil || string(got) != want {
				t.Fatalf("%s: Get(%s) = (%q, %v), want %q", stage, k, got, err, want)
			}
		}
		for i := 0; i < keyspace; i++ {
			k := fmt.Sprintf("key%05d", i)
			if _, exists := model[k]; exists {
				continue
			}
			if _, err := db.Get([]byte(k)); !errors.Is(err, ErrNotFound) {
				t.Fatalf("%s: deleted key %s came back: %v", stage, k, err)
			}
		}

		// The iterator must agree with the model too, in sorted order.
		want := make([]string, 0, len(model))
		for k := range model {
			want = append(want, k)
		}
		sort.Strings(want)

		it, err := db.NewIter()
		if err != nil {
			t.Fatalf("%s: %v", stage, err)
		}
		defer it.Close()
		var got []string
		for ok := it.First(); ok; ok = it.Next() {
			if model[string(it.Key())] != string(it.Value()) {
				t.Fatalf("%s: iterator value for %q = %q, want %q",
					stage, it.Key(), it.Value(), model[string(it.Key())])
			}
			got = append(got, string(it.Key()))
		}
		if len(got) != len(want) {
			t.Fatalf("%s: iterated %d keys, want %d", stage, len(got), len(want))
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("%s: key %d = %q, want %q", stage, i, got[i], want[i])
			}
		}
	}

	verify("live", db)

	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	verify("after compaction", db)

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, Options{MemtableSize: 16 << 10, Sync: false})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	verify("after reopen", db2)

	stats := db2.Stats()
	t.Logf("final shape: tables per level %v", stats.TablesPerLevel)
}

func TestConcurrentReadersAndWriter(t *testing.T) {
	db := openTestDB(t, t.TempDir(), 16<<10)
	defer db.Close()

	const n = 3000
	for i := 0; i < n; i++ {
		if err := db.Set([]byte(fmt.Sprintf("key%05d", i)), []byte("initial")); err != nil {
			t.Fatal(err)
		}
	}

	done := make(chan struct{})
	errCh := make(chan error, 8)
	for r := 0; r < 4; r++ {
		go func() {
			rnd := rand.New(rand.NewSource(int64(r)))
			for {
				select {
				case <-done:
					errCh <- nil
					return
				default:
				}
				k := fmt.Sprintf("key%05d", rnd.Intn(n))
				// Every key always has some value; only the value changes.
				if _, err := db.Get([]byte(k)); err != nil {
					errCh <- fmt.Errorf("concurrent Get(%s): %w", k, err)
					return
				}
			}
		}()
	}

	for i := 0; i < n; i++ {
		if err := db.Set([]byte(fmt.Sprintf("key%05d", i)), []byte("updated")); err != nil {
			t.Fatal(err)
		}
	}
	close(done)
	for i := 0; i < 4; i++ {
		if err := <-errCh; err != nil {
			t.Fatal(err)
		}
	}
}

// TestCompactionKeepsTablesOfPinnedVersion is the deterministic form of the
// race TestConcurrentReadersAndWriter used to hit only occasionally: a reader
// takes a version, compaction retires that version's tables, and the reader
// then opens one of them. The file must still be there until the reader lets
// go of the version.
func TestCompactionKeepsTablesOfPinnedVersion(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir, 16<<10)
	defer db.Close()

	write := func(round int) {
		for i := 0; i < 500; i++ {
			k := []byte(fmt.Sprintf("key%05d", i))
			if err := db.Set(k, []byte(fmt.Sprintf("v%d", round))); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	write(1)

	db.mu.RLock()
	pinned := db.pinCurrentLocked()
	db.mu.RUnlock()

	var oldTables []version.Table
	for _, level := range pinned.Levels {
		oldTables = append(oldTables, level...)
	}
	if len(oldTables) == 0 {
		t.Fatal("expected tables in the pinned version")
	}

	for round := 2; round <= 6; round++ {
		write(round)
	}
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}

	// Compaction has replaced the pinned version's tables, but the reader
	// holding it must still be able to open every one of them.
	for _, tbl := range oldTables {
		if _, _, _, err := db.searchTable(tbl, []byte("key00000"), ^uint64(0)>>8); err != nil {
			t.Fatalf("table %d of a pinned version is unreadable: %v", tbl.FileNum, err)
		}
	}

	db.unpin(pinned)
	for _, tbl := range oldTables {
		if inCurrent(db, tbl.FileNum) {
			continue
		}
		if _, err := os.Stat(version.TablePath(dir, tbl.FileNum)); !os.IsNotExist(err) {
			t.Fatalf("retired table %d still on disk after unpin (stat err %v)", tbl.FileNum, err)
		}
	}

	if v, err := db.Get([]byte("key00000")); err != nil || string(v) != "v6" {
		t.Fatalf("Get after compaction = %q, %v; want v6", v, err)
	}
}

func inCurrent(db *DB, fileNum uint64) bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	for _, level := range db.current.Levels {
		for _, t := range level {
			if t.FileNum == fileNum {
				return true
			}
		}
	}
	return false
}

// TestCloseRemovesTablesHeldByReaders checks that a table whose deletion was
// deferred for a reader does not outlive the database as an orphan file.
func TestCloseRemovesTablesHeldByReaders(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir, 16<<10)

	for round := 1; round <= 6; round++ {
		for i := 0; i < 500; i++ {
			if err := db.Set([]byte(fmt.Sprintf("key%05d", i)), []byte(fmt.Sprintf("v%d", round))); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		if round == 1 {
			db.mu.RLock()
			db.pinCurrentLocked() // a reader that never lets go
			db.mu.RUnlock()
		}
	}
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	if db.pendingCount.Load() == 0 {
		t.Fatal("expected compaction to defer deleting the pinned version's tables")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	live := make(map[string]bool)
	m, err := version.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, level := range m.Levels {
		for _, tbl := range level {
			live[filepath.Base(version.TablePath(dir, tbl.FileNum))] = true
		}
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.sst"))
	for _, f := range files {
		if !live[filepath.Base(f)] {
			t.Errorf("orphan table left after Close: %s", filepath.Base(f))
		}
	}
}

// TestManifestReplaysUnflushedMemtables pins down the cause of a rare data
// loss on reopen: the manifest recorded the active log as the replay start
// even while an older frozen memtable was still waiting to be flushed, so a
// reopen skipped that memtable's log. Holding workMu keeps the background
// flush from running, which makes the window deterministic.
func TestManifestReplaysUnflushedMemtables(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir, 4<<10)

	db.workMu.Lock()
	const n = 2000
	for i := 0; i < n; i++ {
		if err := db.Set([]byte(fmt.Sprintf("key%05d", i)), []byte(fmt.Sprintf("val%05d", i))); err != nil {
			db.workMu.Unlock()
			t.Fatal(err)
		}
	}

	db.mu.RLock()
	frozen := len(db.imm)
	oldest := db.oldestUnflushedLogLocked()
	db.mu.RUnlock()
	if frozen == 0 {
		db.workMu.Unlock()
		t.Fatal("expected frozen memtables waiting to flush")
	}

	if err := db.saveManifest(); err != nil {
		db.workMu.Unlock()
		t.Fatal(err)
	}
	m, err := version.Load(dir)
	if err != nil {
		db.workMu.Unlock()
		t.Fatal(err)
	}
	if m.LogNum != oldest {
		db.workMu.Unlock()
		t.Fatalf("manifest replays from log %d; oldest unflushed log is %d", m.LogNum, oldest)
	}

	// Recovery from exactly this state must see every key.
	db.workMu.Unlock()
	db.crash()

	db = openTestDB(t, dir, 4<<10)
	defer db.Close()
	for i := 0; i < n; i++ {
		mustGet(t, db, fmt.Sprintf("key%05d", i), fmt.Sprintf("val%05d", i))
	}
}
