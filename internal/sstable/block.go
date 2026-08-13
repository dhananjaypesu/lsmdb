package sstable

import (
	"encoding/binary"
	"errors"
)

var errCorruptBlock = errors.New("lsmdb: corrupt sstable block")

// A data block is a run of length-prefixed key/value pairs in sorted order:
//
//	[uvarint keylen][key][uvarint vallen][value] ...
//
// Blocks are kept small (see targetBlockSize) so that a point read pulls a few
// kilobytes rather than the whole table, and so the block index stays compact
// enough to live in memory.
type blockBuilder struct {
	buf     []byte
	count   int
	lastKey []byte
}

func (b *blockBuilder) add(key, value []byte) {
	b.buf = appendPrefixed(b.buf, key)
	b.buf = appendPrefixed(b.buf, value)
	b.lastKey = append(b.lastKey[:0], key...)
	b.count++
}

func (b *blockBuilder) size() int { return len(b.buf) }

func (b *blockBuilder) empty() bool { return b.count == 0 }

func (b *blockBuilder) finish() []byte { return b.buf }

func (b *blockBuilder) reset() {
	b.buf = nil
	b.count = 0
	b.lastKey = b.lastKey[:0]
}

func appendPrefixed(dst, b []byte) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], uint64(len(b)))
	dst = append(dst, tmp[:n]...)
	return append(dst, b...)
}

// readPrefixed decodes one length-prefixed slice and reports bytes consumed.
func readPrefixed(src []byte) (val []byte, n int, err error) {
	length, m := binary.Uvarint(src)
	if m <= 0 {
		return nil, 0, errCorruptBlock
	}
	end := m + int(length)
	if end > len(src) || end < m {
		return nil, 0, errCorruptBlock
	}
	return src[m:end], end, nil
}

// blockIter walks the pairs in a single decoded block.
type blockIter struct {
	data []byte
	pos  int // offset of the current entry
	next int // offset of the following entry
	key  []byte
	val  []byte
	err  error
}

func (it *blockIter) reset() {
	it.pos, it.next = 0, 0
	it.key, it.val, it.err = nil, nil, nil
}

// step decodes the entry at it.next.
func (it *blockIter) step() bool {
	if it.err != nil || it.next >= len(it.data) {
		it.key, it.val = nil, nil
		return false
	}
	it.pos = it.next
	rest := it.data[it.next:]

	key, n, err := readPrefixed(rest)
	if err != nil {
		it.err = err
		return false
	}
	rest = rest[n:]
	consumed := n

	val, n, err := readPrefixed(rest)
	if err != nil {
		it.err = err
		return false
	}
	consumed += n

	it.key, it.val = key, val
	it.next = it.pos + consumed
	return true
}

func (it *blockIter) First() bool {
	it.reset()
	return it.step()
}

func (it *blockIter) Next() bool { return it.step() }

func (it *blockIter) Key() []byte { return it.key }

func (it *blockIter) Value() []byte { return it.val }

func (it *blockIter) Err() error { return it.err }
