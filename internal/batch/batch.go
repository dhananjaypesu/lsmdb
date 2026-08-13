// Package batch defines the atomic unit of writing.
//
// Every write — even a single Set — travels as a batch. That keeps one code
// path for durability and atomicity: the batch is appended to the write-ahead
// log as one record, so a crash either replays all of its mutations or none.
package batch

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/dhananjaypesu/lsmdb/internal/keys"
)

// HeaderLen is the size of the encoded batch header: an 8-byte base sequence
// number followed by a 4-byte record count.
const HeaderLen = 12

var ErrCorrupt = errors.New("lsmdb: corrupt batch encoding")

// Batch accumulates mutations to apply together.
type Batch struct {
	records []byte
	count   uint32
}

// New returns an empty batch.
func New() *Batch { return &Batch{} }

// Set stages a write.
func (b *Batch) Set(key, value []byte) {
	b.records = append(b.records, byte(keys.KindSet))
	b.records = appendBytes(b.records, key)
	b.records = appendBytes(b.records, value)
	b.count++
}

// Delete stages a tombstone. No value is stored: the record's existence is the
// information.
func (b *Batch) Delete(key []byte) {
	b.records = append(b.records, byte(keys.KindDelete))
	b.records = appendBytes(b.records, key)
	b.count++
}

func (b *Batch) Count() uint32 { return b.count }

func (b *Batch) Empty() bool { return b.count == 0 }

// Size approximates the bytes this batch will occupy.
func (b *Batch) Size() int { return len(b.records) + HeaderLen }

// Reset clears the batch for reuse.
func (b *Batch) Reset() {
	b.records = b.records[:0]
	b.count = 0
}

// Encode serializes the batch with seq as the sequence number of its first
// record; subsequent records take consecutive numbers.
func (b *Batch) Encode(seq uint64) []byte {
	out := make([]byte, HeaderLen, HeaderLen+len(b.records))
	binary.LittleEndian.PutUint64(out[0:8], seq)
	binary.LittleEndian.PutUint32(out[8:12], b.count)
	return append(out, b.records...)
}

// Record is one decoded mutation.
type Record struct {
	Kind  keys.Kind
	Key   []byte
	Value []byte
	Seq   uint64
}

// Decode parses an encoded batch. The returned slices alias payload.
func Decode(payload []byte) ([]Record, error) {
	if len(payload) < HeaderLen {
		return nil, fmt.Errorf("%w: payload shorter than header", ErrCorrupt)
	}
	seq := binary.LittleEndian.Uint64(payload[0:8])
	count := binary.LittleEndian.Uint32(payload[8:12])

	rest := payload[HeaderLen:]
	out := make([]Record, 0, count)
	for i := uint32(0); i < count; i++ {
		if len(rest) < 1 {
			return nil, fmt.Errorf("%w: truncated at record %d", ErrCorrupt, i)
		}
		kind := keys.Kind(rest[0])
		rest = rest[1:]

		key, n, err := takeBytes(rest)
		if err != nil {
			return nil, err
		}
		rest = rest[n:]

		var value []byte
		if kind == keys.KindSet {
			value, n, err = takeBytes(rest)
			if err != nil {
				return nil, err
			}
			rest = rest[n:]
		} else if kind != keys.KindDelete {
			return nil, fmt.Errorf("%w: unknown record kind %d", ErrCorrupt, kind)
		}

		out = append(out, Record{Kind: kind, Key: key, Value: value, Seq: seq + uint64(i)})
	}
	return out, nil
}

// SeqOf reads the base sequence number without decoding the records.
func SeqOf(payload []byte) (uint64, bool) {
	if len(payload) < HeaderLen {
		return 0, false
	}
	return binary.LittleEndian.Uint64(payload[0:8]), true
}

// CountOf reads the record count without decoding the records.
func CountOf(payload []byte) (uint32, bool) {
	if len(payload) < HeaderLen {
		return 0, false
	}
	return binary.LittleEndian.Uint32(payload[8:12]), true
}

func appendBytes(dst, b []byte) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], uint64(len(b)))
	dst = append(dst, buf[:n]...)
	return append(dst, b...)
}

// takeBytes reads a length-prefixed slice, returning it and the bytes consumed.
func takeBytes(src []byte) ([]byte, int, error) {
	length, n := binary.Uvarint(src)
	if n <= 0 {
		return nil, 0, fmt.Errorf("%w: bad length prefix", ErrCorrupt)
	}
	end := n + int(length)
	if end > len(src) || end < n {
		return nil, 0, fmt.Errorf("%w: length %d exceeds remaining %d", ErrCorrupt, length, len(src)-n)
	}
	return src[n:end], end, nil
}
