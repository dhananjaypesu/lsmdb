// Package sstable implements the immutable on-disk table format.
//
// A table is written once, in sorted order, and never modified — updates and
// deletes create new records in newer tables and are reconciled by compaction.
// Immutability is what makes reads lock-free and compaction a pure background
// file rewrite.
//
// Layout:
//
//	[data block 0]
//	[data block 1]
//	...
//	[bloom filter over user keys]
//	[block index: last key + offset + length per data block]
//	[footer: fixed-size pointers to the index and filter]
//
// The footer sits last and is a fixed size, so a reader can find everything
// else with a single read from a known offset at the end of the file.
package sstable

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sort"

	"github.com/dhananjaypesu/lsmdb/internal/iter"
	"github.com/dhananjaypesu/lsmdb/internal/keys"
)

const (
	// targetBlockSize is the point at which a data block is flushed. Small
	// enough that a point read transfers little, large enough that the block
	// index stays small.
	targetBlockSize = 4 << 10

	footerLen   = 40
	tableMagic  = uint64(0x6c736d6462303031) // "lsmdb001"
	maxBlockLen = 64 << 20
)

var (
	// ErrCorrupt reports a table that cannot be parsed.
	ErrCorrupt = errors.New("lsmdb: corrupt sstable")
)

// Meta describes a finished table, and is what the level structure indexes on.
type Meta struct {
	FileNum  uint64
	Size     int64
	Smallest []byte // smallest internal key
	Largest  []byte // largest internal key
	Entries  int
}

// Writer builds a table. Keys must be added in ascending internal-key order.
type Writer struct {
	f      *os.File
	buf    *bufio.Writer
	path   string
	offset uint64

	block blockBuilder
	index []indexEntry
	bloom bloomBuilder

	smallest []byte
	largest  []byte
	entries  int
	lastKey  []byte
}

type indexEntry struct {
	lastKey []byte // largest internal key in the block
	offset  uint64
	length  uint64
}

// NewWriter creates a table file.
func NewWriter(path string) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &Writer{f: f, buf: bufio.NewWriterSize(f, 128<<10), path: path}, nil
}

// Add appends a record. internalKey must be strictly greater than the previous
// one; the sorted invariant is what makes the block index and all seeks valid.
func (w *Writer) Add(internalKey, value []byte) error {
	if w.lastKey != nil && keys.Compare(internalKey, w.lastKey) <= 0 {
		return fmt.Errorf("lsmdb: sstable keys must ascend, got %q after %q",
			keys.UserKey(internalKey), keys.UserKey(w.lastKey))
	}
	w.lastKey = append(w.lastKey[:0], internalKey...)

	if w.smallest == nil {
		w.smallest = append([]byte(nil), internalKey...)
	}
	w.largest = append(w.largest[:0], internalKey...)

	w.block.add(internalKey, value)
	w.bloom.add(keys.UserKey(internalKey))
	w.entries++

	if w.block.size() >= targetBlockSize {
		return w.flushBlock()
	}
	return nil
}

func (w *Writer) flushBlock() error {
	if w.block.empty() {
		return nil
	}
	data := w.block.finish()
	if _, err := w.buf.Write(data); err != nil {
		return err
	}
	w.index = append(w.index, indexEntry{
		lastKey: append([]byte(nil), w.block.lastKey...),
		offset:  w.offset,
		length:  uint64(len(data)),
	})
	w.offset += uint64(len(data))
	w.block.reset()
	return nil
}

// Finish writes the filter, index and footer, then closes the file.
func (w *Writer) Finish() (Meta, error) {
	if err := w.flushBlock(); err != nil {
		w.f.Close()
		return Meta{}, err
	}

	filter := w.bloom.finish()
	bloomOffset := w.offset
	if _, err := w.buf.Write(filter); err != nil {
		w.f.Close()
		return Meta{}, err
	}
	w.offset += uint64(len(filter))

	var idxBuf []byte
	for _, e := range w.index {
		idxBuf = appendPrefixed(idxBuf, e.lastKey)
		var tmp [binary.MaxVarintLen64]byte
		n := binary.PutUvarint(tmp[:], e.offset)
		idxBuf = append(idxBuf, tmp[:n]...)
		n = binary.PutUvarint(tmp[:], e.length)
		idxBuf = append(idxBuf, tmp[:n]...)
	}
	indexOffset := w.offset
	if _, err := w.buf.Write(idxBuf); err != nil {
		w.f.Close()
		return Meta{}, err
	}
	w.offset += uint64(len(idxBuf))

	var footer [footerLen]byte
	binary.LittleEndian.PutUint64(footer[0:8], indexOffset)
	binary.LittleEndian.PutUint64(footer[8:16], uint64(len(idxBuf)))
	binary.LittleEndian.PutUint64(footer[16:24], bloomOffset)
	binary.LittleEndian.PutUint64(footer[24:32], uint64(len(filter)))
	binary.LittleEndian.PutUint64(footer[32:40], tableMagic)
	if _, err := w.buf.Write(footer[:]); err != nil {
		w.f.Close()
		return Meta{}, err
	}
	w.offset += footerLen

	if err := w.buf.Flush(); err != nil {
		w.f.Close()
		return Meta{}, err
	}
	// The table must be durable before anything references it, or a crash
	// could leave the level structure pointing at a file that is not there.
	if err := w.f.Sync(); err != nil {
		w.f.Close()
		return Meta{}, err
	}
	if err := w.f.Close(); err != nil {
		return Meta{}, err
	}

	return Meta{
		Size:     int64(w.offset),
		Smallest: w.smallest,
		Largest:  append([]byte(nil), w.largest...),
		Entries:  w.entries,
	}, nil
}

// Abandon closes and removes a partially written table.
func (w *Writer) Abandon() {
	w.f.Close()
	os.Remove(w.path)
}

// ---------------------------------------------------------------------------
// Reader
// ---------------------------------------------------------------------------

// Reader provides point lookups and iteration over a finished table. The index
// and filter are held in memory; data blocks are read on demand.
type Reader struct {
	f      *os.File
	index  []indexEntry
	filter []byte
	size   int64
}

func OpenReader(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if info.Size() < footerLen {
		f.Close()
		return nil, fmt.Errorf("%w: file shorter than a footer", ErrCorrupt)
	}

	var footer [footerLen]byte
	if _, err := f.ReadAt(footer[:], info.Size()-footerLen); err != nil {
		f.Close()
		return nil, err
	}
	if binary.LittleEndian.Uint64(footer[32:40]) != tableMagic {
		f.Close()
		return nil, fmt.Errorf("%w: bad magic", ErrCorrupt)
	}
	indexOffset := binary.LittleEndian.Uint64(footer[0:8])
	indexLen := binary.LittleEndian.Uint64(footer[8:16])
	bloomOffset := binary.LittleEndian.Uint64(footer[16:24])
	bloomLen := binary.LittleEndian.Uint64(footer[24:32])

	if indexLen > maxBlockLen || bloomLen > maxBlockLen ||
		indexOffset+indexLen > uint64(info.Size()) || bloomOffset+bloomLen > uint64(info.Size()) {
		f.Close()
		return nil, fmt.Errorf("%w: footer points outside the file", ErrCorrupt)
	}

	filter := make([]byte, bloomLen)
	if _, err := f.ReadAt(filter, int64(bloomOffset)); err != nil {
		f.Close()
		return nil, err
	}
	idxBuf := make([]byte, indexLen)
	if _, err := f.ReadAt(idxBuf, int64(indexOffset)); err != nil {
		f.Close()
		return nil, err
	}

	index, err := parseIndex(idxBuf)
	if err != nil {
		f.Close()
		return nil, err
	}
	return &Reader{f: f, index: index, filter: filter, size: info.Size()}, nil
}

func parseIndex(buf []byte) ([]indexEntry, error) {
	var out []indexEntry
	for len(buf) > 0 {
		key, n, err := readPrefixed(buf)
		if err != nil {
			return nil, fmt.Errorf("%w: index key", ErrCorrupt)
		}
		buf = buf[n:]

		offset, n := binary.Uvarint(buf)
		if n <= 0 {
			return nil, fmt.Errorf("%w: index offset", ErrCorrupt)
		}
		buf = buf[n:]

		length, n := binary.Uvarint(buf)
		if n <= 0 {
			return nil, fmt.Errorf("%w: index length", ErrCorrupt)
		}
		buf = buf[n:]

		out = append(out, indexEntry{lastKey: key, offset: offset, length: length})
	}
	return out, nil
}

func (r *Reader) Close() error { return r.f.Close() }

// readBlock loads one data block.
func (r *Reader) readBlock(e indexEntry) ([]byte, error) {
	if e.length > maxBlockLen {
		return nil, fmt.Errorf("%w: block length %d", ErrCorrupt, e.length)
	}
	buf := make([]byte, e.length)
	if _, err := r.f.ReadAt(buf, int64(e.offset)); err != nil {
		return nil, err
	}
	return buf, nil
}

// Get returns the newest version of userKey visible at seq.
//
// found=false means this table holds no version of the key and the caller
// should continue to older tables. found=true with deleted=true means the
// newest visible version here is a tombstone, and the search must stop.
func (r *Reader) Get(userKey []byte, seq uint64) (value []byte, deleted, found bool, err error) {
	// The filter answers most misses without touching the disk at all.
	if !bloomMayContain(r.filter, userKey) {
		return nil, false, false, nil
	}

	target := keys.SeekKey(userKey, seq)
	i := r.findBlock(target)
	if i < 0 {
		return nil, false, false, nil
	}

	data, err := r.readBlock(r.index[i])
	if err != nil {
		return nil, false, false, err
	}
	bi := &blockIter{data: data}
	for ok := bi.First(); ok; ok = bi.Next() {
		if keys.Compare(bi.Key(), target) < 0 {
			continue // still on newer versions than our snapshot admits
		}
		if keys.CompareUser(keys.UserKey(bi.Key()), userKey) != 0 {
			return nil, false, false, bi.Err() // walked past the key entirely
		}
		if keys.GetKind(bi.Key()) == keys.KindDelete {
			return nil, true, true, nil
		}
		return bi.Value(), false, true, nil
	}
	return nil, false, false, bi.Err()
}

// findBlock returns the index of the first block whose last key is >= target,
// or -1 when target is past the end of the table.
func (r *Reader) findBlock(target []byte) int {
	i := sort.Search(len(r.index), func(i int) bool {
		return keys.Compare(r.index[i].lastKey, target) >= 0
	})
	if i >= len(r.index) {
		return -1
	}
	return i
}

// NewIter walks every record in the table in sorted order.
func (r *Reader) NewIter() iter.Iterator { return &tableIter{r: r, blockIdx: -1} }

type tableIter struct {
	r        *Reader
	blockIdx int
	bi       blockIter
	err      error
	valid    bool
}

func (it *tableIter) loadBlock(i int) bool {
	if i < 0 || i >= len(it.r.index) {
		it.valid = false
		return false
	}
	data, err := it.r.readBlock(it.r.index[i])
	if err != nil {
		it.err = err
		it.valid = false
		return false
	}
	it.blockIdx = i
	it.bi = blockIter{data: data}
	return true
}

func (it *tableIter) First() bool {
	if !it.loadBlock(0) {
		return false
	}
	it.valid = it.bi.First()
	return it.valid
}

func (it *tableIter) Seek(target []byte) bool {
	i := it.r.findBlock(target)
	if i < 0 {
		it.valid = false
		return false
	}
	if !it.loadBlock(i) {
		return false
	}
	for ok := it.bi.First(); ok; ok = it.bi.Next() {
		if keys.Compare(it.bi.Key(), target) >= 0 {
			it.valid = true
			return true
		}
	}
	// Target falls between this block's last key and the next block's first.
	it.valid = false
	if it.loadBlock(i + 1) {
		it.valid = it.bi.First()
	}
	return it.valid
}

func (it *tableIter) Next() bool {
	if !it.valid {
		return false
	}
	if it.bi.Next() {
		return true
	}
	if it.bi.Err() != nil {
		it.err = it.bi.Err()
		it.valid = false
		return false
	}
	if !it.loadBlock(it.blockIdx + 1) {
		return false
	}
	it.valid = it.bi.First()
	return it.valid
}

func (it *tableIter) Key() []byte {
	if !it.valid {
		return nil
	}
	return it.bi.Key()
}

func (it *tableIter) Value() []byte {
	if !it.valid {
		return nil
	}
	return it.bi.Value()
}

func (it *tableIter) Err() error {
	if it.err != nil {
		return it.err
	}
	return it.bi.Err()
}

func (it *tableIter) Close() error { return nil }

var _ iter.Iterator = (*tableIter)(nil)
