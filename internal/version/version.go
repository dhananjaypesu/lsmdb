// Package version tracks which tables exist and where they live.
package version

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"

	"github.com/dhananjaypesu/lsmdb/internal/keys"
)

// NumLevels is the depth of the tree.
const NumLevels = 7

// L0Trigger is how many level-0 tables may accumulate before compaction is
// forced. Level 0 tables come straight from memtable flushes and their key
// ranges overlap, so every one of them has to be consulted on a read — the
// count is a direct tax on read latency.
const L0Trigger = 4

// BaseLevelSize is the byte budget for level 1; each level below is ten times
// larger. The ratio bounds the number of levels, and with it both read
// amplification and the total work compaction does per byte written.
const BaseLevelSize int64 = 10 << 20

// LevelMultiplier is the size ratio between adjacent levels.
const LevelMultiplier int64 = 10

// Table is the metadata the level structure keeps for one on-disk table.
type Table struct {
	FileNum  uint64 `json:"file_num"`
	Size     int64  `json:"size"`
	Smallest []byte `json:"smallest"` // smallest internal key
	Largest  []byte `json:"largest"`  // largest internal key
	Entries  int    `json:"entries"`
}

// Version is an immutable snapshot of the level structure.
//
// Levels[0] holds overlapping tables ordered oldest-first, so a reader must
// walk it backwards to see newer data first. Levels 1 and below hold disjoint
// tables sorted by key range, which is what allows a binary search instead of
// consulting every file.
type Version struct {
	Levels [][]Table `json:"levels"`

	// pins counts readers currently using this version. While it is above
	// zero, none of the tables it lists may be deleted.
	pins atomic.Int64
}

// Pin marks the version as in use by a reader.
func (v *Version) Pin() { v.pins.Add(1) }

// Unpin releases a Pin and reports whether the version is now unused.
func (v *Version) Unpin() bool { return v.pins.Add(-1) == 0 }

// Pinned reports whether any reader is still using the version.
func (v *Version) Pinned() bool { return v.pins.Load() > 0 }

func NewVersion() *Version {
	return &Version{Levels: make([][]Table, NumLevels)}
}

// Clone returns a deep enough copy to mutate without disturbing readers of the
// original — the slices are copied, the metadata is treated as immutable.
func (v *Version) Clone() *Version {
	out := NewVersion()
	for i := range v.Levels {
		out.Levels[i] = append([]Table(nil), v.Levels[i]...)
	}
	return out
}

// LevelSize totals the bytes at a level.
func (v *Version) LevelSize(level int) int64 {
	var total int64
	for _, t := range v.Levels[level] {
		total += t.Size
	}
	return total
}

// LevelBudget is the size a level may reach before it needs compacting.
func LevelBudget(level int) int64 {
	if level <= 1 {
		return BaseLevelSize
	}
	budget := BaseLevelSize
	for i := 1; i < level; i++ {
		budget *= LevelMultiplier
	}
	return budget
}

// TotalTables counts every table in the version.
func (v *Version) TotalTables() int {
	n := 0
	for _, l := range v.Levels {
		n += len(l)
	}
	return n
}

// SortLevel restores the sorted-by-range invariant for levels 1 and below.
func (v *Version) SortLevel(level int) {
	if level == 0 {
		// Level 0 is ordered by age, not by key, since its ranges overlap.
		sort.Slice(v.Levels[0], func(i, j int) bool {
			return v.Levels[0][i].FileNum < v.Levels[0][j].FileNum
		})
		return
	}
	sort.Slice(v.Levels[level], func(i, j int) bool {
		return keys.Compare(v.Levels[level][i].Smallest, v.Levels[level][j].Smallest) < 0
	})
}

// Overlapping returns the tables at a level whose key range intersects
// [smallestUser, largestUser].
func (v *Version) Overlapping(level int, smallestUser, largestUser []byte) []Table {
	var out []Table
	for _, t := range v.Levels[level] {
		if keys.CompareUser(keys.UserKey(t.Largest), smallestUser) < 0 {
			continue // entirely before the range
		}
		if keys.CompareUser(keys.UserKey(t.Smallest), largestUser) > 0 {
			continue // entirely after the range
		}
		out = append(out, t)
	}
	return out
}

// MayContain reports whether a table's key range covers a user key.
func (t Table) MayContain(userKey []byte) bool {
	return keys.CompareUser(userKey, keys.UserKey(t.Smallest)) >= 0 &&
		keys.CompareUser(userKey, keys.UserKey(t.Largest)) <= 0
}

// ---------------------------------------------------------------------------
// Manifest
// ---------------------------------------------------------------------------

// Manifest is the durable record of everything the engine needs to reopen: the
// level structure, the next file number to hand out, the highest sequence
// number issued, and which write-ahead log is still live.
type Manifest struct {
	NextFileNum  uint64    `json:"next_file_num"`
	LastSequence uint64    `json:"last_sequence"`
	LogNum       uint64    `json:"log_num"`
	Levels       [][]Table `json:"levels"`
}

const manifestName = "MANIFEST"

func manifestPath(dir string) string { return filepath.Join(dir, manifestName) }

// Load reads the manifest. A missing manifest means a fresh database.
func Load(dir string) (*Manifest, error) {
	data, err := os.ReadFile(manifestPath(dir))
	if err != nil {
		if os.IsNotExist(err) {
			return &Manifest{NextFileNum: 1, Levels: make([][]Table, NumLevels)}, nil
		}
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("lsmdb: corrupt manifest: %w", err)
	}
	if m.NextFileNum == 0 {
		m.NextFileNum = 1
	}
	// Tolerate a manifest written when NumLevels was smaller.
	for len(m.Levels) < NumLevels {
		m.Levels = append(m.Levels, nil)
	}
	return &m, nil
}

// Save writes the manifest atomically.
//
// The write goes to a temporary file that is fsynced and then renamed over the
// real one. rename(2) is atomic within a directory, so a crash leaves either
// the previous manifest or the new one — never a half-written file that would
// make the database unopenable.
func Save(dir string, m *Manifest) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	// A unique temp name matters: two concurrent savers sharing one path
	// would have the first rename steal the second's file out from under it.
	f, err := os.CreateTemp(dir, "MANIFEST.tmp.*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, manifestPath(dir)); err != nil {
		os.Remove(tmp)
		return err
	}
	// Fsync the directory too, or the rename itself may not survive a crash.
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
	return nil
}

// TablePath is the on-disk name of a table file.
func TablePath(dir string, fileNum uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.sst", fileNum))
}
