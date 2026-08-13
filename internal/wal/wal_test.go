package wal

import (
	"os"
	"testing"
)

func writeRecords(t *testing.T, dir string, num uint64, payloads ...string) {
	t.Helper()
	w, err := Create(dir, num)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range payloads {
		if err := w.Write([]byte(p)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func readAll(t *testing.T, path string) []string {
	t.Helper()
	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	var out []string
	for {
		p, ok, err := r.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return out
		}
		out = append(out, string(p))
	}
}

func TestRoundTrip(t *testing.T) {
	dir := t.TempDir()
	writeRecords(t, dir, 1, "first", "second", "third")

	got := readAll(t, SegmentPath(dir, 1))
	want := []string{"first", "second", "third"}
	if len(got) != len(want) {
		t.Fatalf("read %d records, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("record %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestTornTailIsDroppedNotReported(t *testing.T) {
	dir := t.TempDir()
	writeRecords(t, dir, 1, "keep-one", "keep-two", "lost-to-the-crash")
	path := SegmentPath(dir, 1)

	// Simulate power loss partway through the final append.
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, info.Size()-4); err != nil {
		t.Fatal(err)
	}

	// The partial record was never acknowledged to a writer, so recovery must
	// treat it as absent rather than as corruption.
	got := readAll(t, path)
	if len(got) != 2 || got[0] != "keep-one" || got[1] != "keep-two" {
		t.Fatalf("recovered %v, want the two complete records", got)
	}
}

func TestCorruptRecordStopsReplay(t *testing.T) {
	dir := t.TempDir()
	writeRecords(t, dir, 1, "good", "alsogood")
	path := SegmentPath(dir, 1)

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Flip a byte inside the first record's payload; its CRC no longer matches.
	data[recordHeaderLen+1] ^= 0xff
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	if got := readAll(t, path); len(got) != 0 {
		t.Fatalf("replay returned %v past a checksum failure", got)
	}
}

func TestRepairTruncatesPartialRecord(t *testing.T) {
	dir := t.TempDir()
	writeRecords(t, dir, 1, "one", "two", "three")
	path := SegmentPath(dir, 1)

	info, _ := os.Stat(path)
	if err := os.Truncate(path, info.Size()-4); err != nil {
		t.Fatal(err)
	}
	if err := Repair(path); err != nil {
		t.Fatal(err)
	}

	repaired, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if repaired.Size() >= info.Size()-4 {
		t.Fatalf("repair did not trim the partial record (size %d)", repaired.Size())
	}

	// After repair the segment must accept new records cleanly, which is the
	// whole point: a torn tail must not poison every future append.
	w, err := Create(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write([]byte("four")); err != nil {
		t.Fatal(err)
	}
	w.Sync()
	w.Close()

	got := readAll(t, path)
	want := []string{"one", "two", "four"}
	if len(got) != len(want) {
		t.Fatalf("after repair read %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("after repair record %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestOversizedRecordRejected(t *testing.T) {
	dir := t.TempDir()
	w, err := Create(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.Write(make([]byte, MaxRecordSize+1)); err == nil {
		t.Fatal("accepted a record past the size limit")
	}
}

func TestReadMissingSegment(t *testing.T) {
	if _, err := Open(SegmentPath(t.TempDir(), 99)); err == nil {
		t.Fatal("opened a segment that does not exist")
	}
	// Repair on a missing segment is a no-op, not an error: a fresh database
	// has no logs to repair.
	if err := Repair(SegmentPath(t.TempDir(), 99)); err != nil {
		t.Fatalf("Repair on a missing segment returned %v", err)
	}
}
