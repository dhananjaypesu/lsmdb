package batch

import (
	"testing"

	"github.com/dhananjaypesu/lsmdb/internal/keys"
)

func TestEncodeDecodeAssignsConsecutiveSequences(t *testing.T) {
	b := New()
	b.Set([]byte("a"), []byte("1"))
	b.Delete([]byte("b"))
	b.Set([]byte("c"), []byte("3"))

	if b.Count() != 3 {
		t.Fatalf("Count = %d, want 3", b.Count())
	}

	recs, err := Decode(b.Encode(100))
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 3 {
		t.Fatalf("decoded %d records, want 3", len(recs))
	}

	// Each record in a batch gets its own sequence number, so later records
	// in the same batch correctly shadow earlier ones for the same key.
	want := []struct {
		key  string
		val  string
		kind keys.Kind
		seq  uint64
	}{
		{"a", "1", keys.KindSet, 100},
		{"b", "", keys.KindDelete, 101},
		{"c", "3", keys.KindSet, 102},
	}
	for i, w := range want {
		r := recs[i]
		if string(r.Key) != w.key || string(r.Value) != w.val || r.Kind != w.kind || r.Seq != w.seq {
			t.Fatalf("record %d = (%q,%q,%v,%d), want (%q,%q,%v,%d)",
				i, r.Key, r.Value, r.Kind, r.Seq, w.key, w.val, w.kind, w.seq)
		}
	}
}

func TestEmptyValuesAndKeysRoundTrip(t *testing.T) {
	b := New()
	b.Set([]byte("k"), nil) // empty value is distinct from a delete
	b.Set(nil, []byte("v")) // empty key is legal
	recs, err := Decode(b.Encode(1))
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("decoded %d records, want 2", len(recs))
	}
	if recs[0].Kind != keys.KindSet || len(recs[0].Value) != 0 {
		t.Fatal("empty value did not survive as a set")
	}
	if len(recs[1].Key) != 0 {
		t.Fatal("empty key did not round trip")
	}
}

func TestResetClearsState(t *testing.T) {
	b := New()
	b.Set([]byte("a"), []byte("1"))
	b.Reset()
	if !b.Empty() || b.Count() != 0 {
		t.Fatal("Reset left records behind")
	}
}

func TestDecodeRejectsTruncatedInput(t *testing.T) {
	b := New()
	b.Set([]byte("key"), []byte("value"))
	full := b.Encode(1)

	if _, err := Decode(full[:HeaderLen-1]); err == nil {
		t.Fatal("decoded a payload shorter than the header")
	}
	// A payload whose header promises a record the body does not contain must
	// be rejected rather than read past the end.
	if _, err := Decode(full[:len(full)-3]); err == nil {
		t.Fatal("decoded a truncated record")
	}
}

func TestDecodeRejectsUnknownKind(t *testing.T) {
	b := New()
	b.Set([]byte("k"), []byte("v"))
	enc := b.Encode(1)
	enc[HeaderLen] = 99 // corrupt the kind byte
	if _, err := Decode(enc); err == nil {
		t.Fatal("decoded a record with an unknown kind")
	}
}
