package keys

import (
	"sort"
	"testing"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	ik := New([]byte("hello"), 42, KindSet)
	if got := string(UserKey(ik)); got != "hello" {
		t.Fatalf("UserKey = %q", got)
	}
	if got := Sequence(ik); got != 42 {
		t.Fatalf("Sequence = %d, want 42", got)
	}
	if got := GetKind(ik); got != KindSet {
		t.Fatalf("GetKind = %v, want set", got)
	}

	del := New([]byte("hello"), 43, KindDelete)
	if GetKind(del) != KindDelete {
		t.Fatal("tombstone kind was not preserved")
	}
	// An empty user key is legal and must survive the trailer round trip.
	empty := New(nil, 1, KindSet)
	if len(UserKey(empty)) != 0 || Sequence(empty) != 1 {
		t.Fatal("empty user key did not round trip")
	}
}

func TestMaxSequenceRoundTrips(t *testing.T) {
	// The trailer packs the sequence into 56 bits; the largest value must not
	// collide with the kind bits underneath it.
	ik := New([]byte("k"), MaxSequence, KindSet)
	if got := Sequence(ik); got != MaxSequence {
		t.Fatalf("Sequence = %d, want %d", got, MaxSequence)
	}
	if GetKind(ik) != KindSet {
		t.Fatal("kind was corrupted by a maximal sequence")
	}
}

func TestOrderingIsUserKeyAscendingThenSequenceDescending(t *testing.T) {
	in := [][]byte{
		New([]byte("b"), 1, KindSet),
		New([]byte("a"), 1, KindSet),
		New([]byte("a"), 9, KindSet),
		New([]byte("a"), 5, KindSet),
		New([]byte("c"), 3, KindSet),
	}
	sort.Slice(in, func(i, j int) bool { return Compare(in[i], in[j]) < 0 })

	type pair struct {
		key string
		seq uint64
	}
	want := []pair{{"a", 9}, {"a", 5}, {"a", 1}, {"b", 1}, {"c", 3}}
	for i, w := range want {
		if string(UserKey(in[i])) != w.key || Sequence(in[i]) != w.seq {
			t.Fatalf("position %d = (%q, %d), want (%q, %d)",
				i, UserKey(in[i]), Sequence(in[i]), w.key, w.seq)
		}
	}
}

func TestSeekKeySortsBeforeEveryOlderVersion(t *testing.T) {
	// Seeking at snapshot 5 must land at or after (k,5) and before (k,4),
	// which is what lets a reader find the newest visible version in one step.
	target := SeekKey([]byte("k"), 5)
	if Compare(New([]byte("k"), 9, KindSet), target) >= 0 {
		t.Fatal("a version newer than the snapshot did not sort before the seek target")
	}
	if Compare(New([]byte("k"), 5, KindSet), target) != 0 {
		t.Fatal("the seek target did not match a set at the same sequence")
	}
	if Compare(New([]byte("k"), 4, KindSet), target) <= 0 {
		t.Fatal("an older version did not sort after the seek target")
	}
	// A tombstone at the snapshot sequence must still be reachable.
	if Compare(New([]byte("k"), 5, KindDelete), target) <= 0 {
		t.Fatal("a tombstone at the snapshot sequence sorted before the seek target")
	}
}

func TestPrefixKeysOrderCorrectly(t *testing.T) {
	// "a" must sort before "ab" — a bug here would corrupt every range scan.
	if Compare(New([]byte("a"), 1, KindSet), New([]byte("ab"), 1, KindSet)) >= 0 {
		t.Fatal("prefix key did not sort before its extension")
	}
}
