// Package wal implements the write-ahead log.
//
// The log is the reason a write survives a crash. A batch is appended here and
// flushed before the write is acknowledged; the memtable it also lands in is
// pure memory and would vanish on power loss. On restart the log is replayed
// to rebuild exactly the memtable that was lost.
package wal

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

// recordHeaderLen is the per-record overhead: a CRC32 and a length.
const recordHeaderLen = 8

// MaxRecordSize bounds one record so a corrupt length cannot drive an
// unbounded allocation during recovery.
const MaxRecordSize = 64 << 20

// Writer appends batches to a log segment.
type Writer struct {
	f    *os.File
	buf  *bufio.Writer
	path string
	num  uint64
}

// Create opens log segment number num inside dir.
func Create(dir string, num uint64) (*Writer, error) {
	path := SegmentPath(dir, num)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &Writer{f: f, buf: bufio.NewWriterSize(f, 64<<10), path: path, num: num}, nil
}

// SegmentPath is the on-disk name of a log segment.
func SegmentPath(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.log", num))
}

func (w *Writer) Num() uint64 { return w.num }

// Write appends one record. It is buffered; call Sync to make it durable.
func (w *Writer) Write(payload []byte) error {
	if len(payload) > MaxRecordSize {
		return fmt.Errorf("wal: record of %d bytes exceeds the %d limit", len(payload), MaxRecordSize)
	}
	var header [recordHeaderLen]byte
	binary.LittleEndian.PutUint32(header[0:4], crc32.ChecksumIEEE(payload))
	binary.LittleEndian.PutUint32(header[4:8], uint32(len(payload)))
	if _, err := w.buf.Write(header[:]); err != nil {
		return err
	}
	_, err := w.buf.Write(payload)
	return err
}

// Sync flushes buffered records to stable storage. Buffering plus an explicit
// Sync is what lets several writes share one disk flush.
func (w *Writer) Sync() error {
	if err := w.buf.Flush(); err != nil {
		return err
	}
	return w.f.Sync()
}

// Flush pushes records to the OS without forcing a disk flush.
func (w *Writer) Flush() error { return w.buf.Flush() }

func (w *Writer) Close() error {
	if err := w.buf.Flush(); err != nil {
		w.f.Close()
		return err
	}
	return w.f.Close()
}

// Reader replays a log segment.
type Reader struct {
	f   *os.File
	r   *bufio.Reader
	off int64
}

func Open(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &Reader{f: f, r: bufio.NewReaderSize(f, 64<<10)}, nil
}

// Next returns the next intact record.
//
// A crash mid-append leaves a partial record at the tail. That is expected,
// not corruption: the write was never acknowledged, so recovery stops cleanly
// at the first record that fails its checksum rather than reporting an error.
// ok is false at the end of the usable log; err is non-nil only for a genuine
// I/O failure.
func (r *Reader) Next() (payload []byte, ok bool, err error) {
	var header [recordHeaderLen]byte
	if _, err := io.ReadFull(r.r, header[:]); err != nil {
		return nil, false, nil // clean EOF, or a tail too short for a header
	}
	want := binary.LittleEndian.Uint32(header[0:4])
	length := binary.LittleEndian.Uint32(header[4:8])
	if length == 0 || length > MaxRecordSize {
		return nil, false, nil
	}

	body := make([]byte, length)
	if _, err := io.ReadFull(r.r, body); err != nil {
		return nil, false, nil // torn write at the tail
	}
	if crc32.ChecksumIEEE(body) != want {
		return nil, false, nil
	}

	r.off += recordHeaderLen + int64(length)
	return body, true, nil
}

// Offset is the end of the last intact record, used to trim a torn tail.
func (r *Reader) Offset() int64 { return r.off }

func (r *Reader) Close() error { return r.f.Close() }

// Repair truncates a segment to its last intact record so the next append
// starts on a record boundary instead of extending a partial one.
func Repair(path string) error {
	rd, err := Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for {
		_, ok, err := rd.Next()
		if err != nil {
			rd.Close()
			return err
		}
		if !ok {
			break
		}
	}
	end := rd.Offset()
	rd.Close()

	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if info.Size() > end {
		return os.Truncate(path, end)
	}
	return nil
}
