// Command lsmbench measures the engine across the workloads an LSM tree is
// meant to be good and bad at: sequential and random writes, point reads that
// hit, point reads that miss (where bloom filters do their work), and scans.
package main

import (
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"time"

	"github.com/dhananjaypesu/lsmdb"
)

func main() {
	var (
		dir      = flag.String("dir", "./benchdata", "database directory")
		n        = flag.Int("n", 200000, "number of keys")
		valSize  = flag.Int("value-size", 100, "value size in bytes")
		memtable = flag.Int64("memtable", 4<<20, "memtable size in bytes")
		sync     = flag.Bool("sync", false, "fsync the write-ahead log on every write")
		keep     = flag.Bool("keep", false, "keep the database directory afterwards")
	)
	flag.Parse()

	if err := run(*dir, *n, *valSize, *memtable, *sync, *keep); err != nil {
		fmt.Fprintf(os.Stderr, "lsmbench: %v\n", err)
		os.Exit(1)
	}
}

func run(dir string, n, valSize int, memtableSize int64, sync, keep bool) error {
	os.RemoveAll(dir)
	if !keep {
		defer os.RemoveAll(dir)
	}

	db, err := lsmdb.Open(dir, lsmdb.Options{MemtableSize: memtableSize, Sync: sync})
	if err != nil {
		return err
	}
	defer db.Close()

	value := make([]byte, valSize)
	for i := range value {
		value[i] = byte('a' + i%26)
	}

	fmt.Printf("keys=%d value=%dB memtable=%dMB fsync=%v\n\n", n, valSize, memtableSize>>20, sync)

	// --- sequential writes -------------------------------------------------
	seqLat := make([]time.Duration, 0, n)
	start := time.Now()
	for i := 0; i < n; i++ {
		t0 := time.Now()
		// Only even-numbered keys are stored, leaving the odd ones absent but
		// interleaved inside the stored range — see the miss benchmark below.
		if err := db.Set([]byte(fmt.Sprintf("key%09d", i*2)), value); err != nil {
			return err
		}
		seqLat = append(seqLat, time.Since(t0))
	}
	report("sequential write", len(seqLat), time.Since(start), seqLat)

	// --- batched writes ----------------------------------------------------
	// With fsync on, a single-write workload pays one disk flush per write.
	// Grouping writes into batches amortizes that flush across the whole
	// batch, which is the difference between hundreds and tens of thousands of
	// writes per second on the same hardware.
	const batchSize = 100
	batchLat := make([]time.Duration, 0, n/batchSize)
	batched := 0
	start = time.Now()
	for i := 0; i < n; i += batchSize {
		b := lsmdb.NewBatch()
		for j := 0; j < batchSize && i+j < n; j++ {
			b.Set([]byte(fmt.Sprintf("batch%09d", (i+j)*2)), value)
			batched++
		}
		t0 := time.Now()
		if err := db.Write(b); err != nil {
			return err
		}
		batchLat = append(batchLat, time.Since(t0))
	}
	elapsedBatch := time.Since(start)
	sort.Slice(batchLat, func(i, j int) bool { return batchLat[i] < batchLat[j] })
	fmt.Printf("%-20s %10d ops  %8.0f ops/sec   p50 %-9s p99 %-9s (%d per batch)\n",
		"batched write", batched, float64(batched)/elapsedBatch.Seconds(),
		batchLat[len(batchLat)/2].Round(time.Microsecond),
		batchLat[len(batchLat)*99/100].Round(time.Microsecond), batchSize)

	// --- random overwrites -------------------------------------------------
	// Overwriting scattered keys is the workload that generates compaction
	// work, since every level ends up holding a version of the same key.
	rnd := rand.New(rand.NewSource(1))
	randLat := make([]time.Duration, 0, n/2)
	start = time.Now()
	for i := 0; i < n/2; i++ {
		t0 := time.Now()
		if err := db.Set([]byte(fmt.Sprintf("key%09d", rnd.Intn(n)*2)), value); err != nil {
			return err
		}
		randLat = append(randLat, time.Since(t0))
	}
	report("random overwrite", len(randLat), time.Since(start), randLat)

	if err := db.Compact(); err != nil {
		return err
	}

	// --- point reads that hit ----------------------------------------------
	const reads = 100000
	hitLat := make([]time.Duration, 0, reads)
	start = time.Now()
	for i := 0; i < reads; i++ {
		t0 := time.Now()
		if _, err := db.Get([]byte(fmt.Sprintf("key%09d", rnd.Intn(n)*2))); err != nil {
			return fmt.Errorf("read hit failed: %w", err)
		}
		hitLat = append(hitLat, time.Since(t0))
	}
	report("point read (hit)", len(hitLat), time.Since(start), hitLat)

	// --- point reads that miss ---------------------------------------------
	// The absent keys are the odd numbers interleaved among the stored even
	// ones. That matters: a key outside the stored range is rejected by a
	// cheap min/max check and never reaches the filter, so probing outside the
	// range would measure nothing. These fall inside every table's range, so
	// the bloom filter is what has to reject them.
	missLat := make([]time.Duration, 0, reads)
	start = time.Now()
	for i := 0; i < reads; i++ {
		t0 := time.Now()
		_, err := db.Get([]byte(fmt.Sprintf("key%09d", rnd.Intn(n)*2+1)))
		if err != lsmdb.ErrNotFound {
			return fmt.Errorf("expected ErrNotFound, got %v", err)
		}
		missLat = append(missLat, time.Since(t0))
	}
	report("point read (miss)", len(missLat), time.Since(start), missLat)

	// --- full scan ---------------------------------------------------------
	start = time.Now()
	it, err := db.NewIter()
	if err != nil {
		return err
	}
	scanned := 0
	for ok := it.First(); ok; ok = it.Next() {
		scanned++
	}
	scanErr := it.Err()
	it.Close()
	if scanErr != nil {
		return scanErr
	}
	elapsed := time.Since(start)
	fmt.Printf("%-20s %10d keys  %8.0f keys/sec  %s total\n",
		"full scan", scanned, float64(scanned)/elapsed.Seconds(), elapsed.Round(time.Millisecond))

	// --- shape and amplification -------------------------------------------
	s := db.Stats()
	fmt.Printf("\ntables per level   %v\n", s.TablesPerLevel)
	fmt.Printf("bytes per level    %v\n", humanLevels(s.BytesPerLevel))
	fmt.Printf("user bytes         %.1f MB\n", float64(s.UserBytes)/(1<<20))
	fmt.Printf("wal bytes          %.1f MB\n", float64(s.WALBytes)/(1<<20))
	fmt.Printf("table bytes        %.1f MB\n", float64(s.TableBytes)/(1<<20))
	fmt.Printf("write amplification %.2fx\n", s.WriteAmplification())
	return nil
}

func report(name string, ops int, elapsed time.Duration, lat []time.Duration) {
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	pct := func(p float64) time.Duration {
		if len(lat) == 0 {
			return 0
		}
		i := int(p / 100 * float64(len(lat)))
		if i >= len(lat) {
			i = len(lat) - 1
		}
		return lat[i]
	}
	fmt.Printf("%-20s %10d ops  %8.0f ops/sec   p50 %-9s p99 %-9s max %s\n",
		name, ops, float64(ops)/elapsed.Seconds(),
		pct(50).Round(time.Microsecond), pct(99).Round(time.Microsecond),
		lat[len(lat)-1].Round(time.Microsecond))
}

func humanLevels(bytes []int64) []string {
	out := make([]string, len(bytes))
	for i, b := range bytes {
		switch {
		case b >= 1<<20:
			out[i] = fmt.Sprintf("%.1fM", float64(b)/(1<<20))
		case b >= 1<<10:
			out[i] = fmt.Sprintf("%.0fK", float64(b)/(1<<10))
		default:
			out[i] = fmt.Sprintf("%d", b)
		}
	}
	return out
}
