// Package keys defines the internal key encoding that gives the engine its
// multi-version semantics.
//
// An LSM tree never updates data in place: a write appends a new version and
// a delete appends a tombstone. Every record therefore has to carry enough
// information to say which version it is and whether it represents a deletion.
// That is what the 8-byte trailer appended to each user key does.
package keys

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

// Kind distinguishes a live value from a deletion marker.
type Kind uint8

const (
	// KindDelete is a tombstone: the key is absent as of this sequence number.
	// It cannot simply be removed at write time, because older versions of the
	// key may still exist in lower levels; it is dropped during compaction
	// once nothing below can be shadowing it.
	KindDelete Kind = 0
	// KindSet carries a value.
	KindSet Kind = 1

	// KindMaxForSeek is the kind used when building a seek target. It must be
	// the largest valid kind so that a seek to (user key, seq) lands on the
	// newest record at or below seq rather than skipping past it.
	KindMaxForSeek = KindSet
)

// TrailerLen is the number of bytes appended to a user key.
const TrailerLen = 8

// MaxSequence is the largest representable sequence number: the trailer packs
// the sequence into the high 56 bits and the kind into the low 8.
const MaxSequence uint64 = (1 << 56) - 1

func (k Kind) String() string {
	switch k {
	case KindDelete:
		return "del"
	case KindSet:
		return "set"
	}
	return fmt.Sprintf("kind(%d)", uint8(k))
}

// Encode appends the internal encoding of (userKey, seq, kind) to dst.
func Encode(dst, userKey []byte, seq uint64, kind Kind) []byte {
	dst = append(dst, userKey...)
	var trailer [TrailerLen]byte
	binary.LittleEndian.PutUint64(trailer[:], seq<<8|uint64(kind))
	return append(dst, trailer[:]...)
}

// New allocates an internal key.
func New(userKey []byte, seq uint64, kind Kind) []byte {
	return Encode(make([]byte, 0, len(userKey)+TrailerLen), userKey, seq, kind)
}

// UserKey strips the trailer.
func UserKey(internalKey []byte) []byte {
	if len(internalKey) < TrailerLen {
		return nil
	}
	return internalKey[:len(internalKey)-TrailerLen]
}

func trailer(internalKey []byte) uint64 {
	return binary.LittleEndian.Uint64(internalKey[len(internalKey)-TrailerLen:])
}

// Sequence reports the version stamp of an internal key.
func Sequence(internalKey []byte) uint64 {
	if len(internalKey) < TrailerLen {
		return 0
	}
	return trailer(internalKey) >> 8
}

// GetKind reports whether the record is a value or a tombstone.
func GetKind(internalKey []byte) Kind {
	if len(internalKey) < TrailerLen {
		return KindSet
	}
	return Kind(trailer(internalKey) & 0xff)
}

// Compare orders internal keys: user key ascending, then sequence number
// *descending*.
//
// The descending half is what makes a scan cheap. All versions of one key sit
// together with the newest first, so a reader looking for "the newest version
// at or below snapshot S" seeks once and walks forward until the sequence
// drops to S — no backward scanning and no scanning past older versions it
// does not care about.
func Compare(a, b []byte) int {
	if c := bytes.Compare(UserKey(a), UserKey(b)); c != 0 {
		return c
	}
	ta, tb := trailer(a), trailer(b)
	switch {
	case ta > tb:
		return -1 // larger trailer (newer) sorts first
	case ta < tb:
		return 1
	default:
		return 0
	}
}

// SeekKey builds the target for finding the newest version of userKey visible
// at seq.
func SeekKey(userKey []byte, seq uint64) []byte {
	return New(userKey, seq, KindMaxForSeek)
}

// CompareUser compares user keys.
func CompareUser(a, b []byte) int { return bytes.Compare(a, b) }
