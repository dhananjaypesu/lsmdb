package version

import (
	"path/filepath"
	"testing"

	"github.com/dhananjaypesu/lsmdb/internal/keys"
)

func tbl(num uint64, lo, hi string, size int64) Table {
	return Table{
		FileNum:  num,
		Size:     size,
		Smallest: keys.New([]byte(lo), 1, keys.KindSet),
		Largest:  keys.New([]byte(hi), 1, keys.KindSet),
	}
}

func TestLevelBudgetGrowsGeometrically(t *testing.T) {
	// Levels 0 and 1 share the base budget; each level below is ten times the
	// one above, which is what bounds the number of levels a read must consult.
	if got := LevelBudget(1); got != BaseLevelSize {
		t.Fatalf("LevelBudget(1) = %d, want %d", got, BaseLevelSize)
	}
	if got := LevelBudget(2); got != BaseLevelSize*10 {
		t.Fatalf("LevelBudget(2) = %d, want %d", got, BaseLevelSize*10)
	}
	if got := LevelBudget(3); got != BaseLevelSize*100 {
		t.Fatalf("LevelBudget(3) = %d, want %d", got, BaseLevelSize*100)
	}
}

func TestOverlappingSelectsIntersectingTablesOnly(t *testing.T) {
	v := NewVersion()
	v.Levels[1] = []Table{
		tbl(1, "a", "c", 10),
		tbl(2, "e", "g", 10),
		tbl(3, "m", "q", 10),
	}

	cases := []struct {
		name     string
		lo, hi   string
		wantNums []uint64
	}{
		{"spanning two tables", "b", "f", []uint64{1, 2}},
		{"inside one table", "n", "o", []uint64{3}},
		{"gap between tables", "h", "l", nil},
		{"touching a boundary", "c", "c", []uint64{1}},
		{"covering everything", "a", "z", []uint64{1, 2, 3}},
		{"entirely before", "A", "Z", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := v.Overlapping(1, []byte(tc.lo), []byte(tc.hi))
			if len(got) != len(tc.wantNums) {
				t.Fatalf("got %d tables, want %d", len(got), len(tc.wantNums))
			}
			for i, num := range tc.wantNums {
				if got[i].FileNum != num {
					t.Fatalf("table %d = file %d, want %d", i, got[i].FileNum, num)
				}
			}
		})
	}
}

func TestMayContain(t *testing.T) {
	tb := tbl(1, "d", "h", 10)
	for _, k := range []string{"d", "e", "h"} {
		if !tb.MayContain([]byte(k)) {
			t.Fatalf("MayContain(%q) = false, want true", k)
		}
	}
	for _, k := range []string{"c", "i", "z"} {
		if tb.MayContain([]byte(k)) {
			t.Fatalf("MayContain(%q) = true, want false", k)
		}
	}
}

func TestSortLevelOrdersByAgeAtLevelZeroAndByRangeBelow(t *testing.T) {
	v := NewVersion()
	// Level 0 tables overlap, so they are ordered by file number — that is,
	// by age, which is the order a reader needs to see newest data first.
	v.Levels[0] = []Table{tbl(3, "a", "z", 1), tbl(1, "a", "z", 1), tbl(2, "a", "z", 1)}
	v.SortLevel(0)
	for i, want := range []uint64{1, 2, 3} {
		if v.Levels[0][i].FileNum != want {
			t.Fatalf("level 0 position %d = file %d, want %d", i, v.Levels[0][i].FileNum, want)
		}
	}

	// Deeper levels are disjoint and sorted by key range so a lookup can
	// binary search instead of scanning.
	v.Levels[1] = []Table{tbl(9, "m", "q", 1), tbl(8, "a", "c", 1)}
	v.SortLevel(1)
	if string(keys.UserKey(v.Levels[1][0].Smallest)) != "a" {
		t.Fatal("level 1 was not sorted by key range")
	}
}

func TestManifestRoundTrip(t *testing.T) {
	dir := t.TempDir()

	// A missing manifest must read as a usable empty database, not an error.
	m, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if m.NextFileNum != 1 || len(m.Levels) != NumLevels {
		t.Fatalf("fresh manifest = %+v", m)
	}

	m.NextFileNum = 42
	m.LastSequence = 900
	m.LogNum = 7
	m.Levels[1] = []Table{tbl(5, "a", "c", 1234)}
	if err := Save(dir, m); err != nil {
		t.Fatal(err)
	}

	got, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got.NextFileNum != 42 || got.LastSequence != 900 || got.LogNum != 7 {
		t.Fatalf("reloaded manifest = %+v", got)
	}
	if len(got.Levels[1]) != 1 || got.Levels[1][0].FileNum != 5 || got.Levels[1][0].Size != 1234 {
		t.Fatalf("reloaded level 1 = %+v", got.Levels[1])
	}
	if string(keys.UserKey(got.Levels[1][0].Smallest)) != "a" {
		t.Fatal("table key range did not survive the round trip")
	}
}

func TestSaveLeavesNoTemporaryFiles(t *testing.T) {
	dir := t.TempDir()
	m, _ := Load(dir)
	for i := 0; i < 5; i++ {
		if err := Save(dir, m); err != nil {
			t.Fatal(err)
		}
	}
	// The atomic rename must not leave scratch files accumulating in the
	// database directory.
	leftovers, err := filepath.Glob(filepath.Join(dir, "MANIFEST.tmp*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(leftovers) != 0 {
		t.Fatalf("Save left temporary files behind: %v", leftovers)
	}
}

func TestLevelSizeAndTotals(t *testing.T) {
	v := NewVersion()
	v.Levels[1] = []Table{tbl(1, "a", "c", 100), tbl(2, "d", "f", 250)}
	if got := v.LevelSize(1); got != 350 {
		t.Fatalf("LevelSize(1) = %d, want 350", got)
	}
	if got := v.TotalTables(); got != 2 {
		t.Fatalf("TotalTables = %d, want 2", got)
	}

	// Clone must be independent: compaction builds the next version from it
	// while readers still hold the old one.
	c := v.Clone()
	c.Levels[1] = append(c.Levels[1], tbl(3, "x", "z", 1))
	if v.TotalTables() != 2 {
		t.Fatal("mutating a clone changed the original version")
	}
}
