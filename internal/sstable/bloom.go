package sstable

// A Bloom filter turns most lookups for absent keys into a memory check
// instead of a disk read. In an LSM tree a point read may have to consult one
// table per level, and all but one of those consultations is usually a miss —
// so the filter removes the majority of the I/O a read would otherwise do.
//
// The filter never produces a false negative, so a "no" is authoritative and
// the table can be skipped outright. A false positive only costs one wasted
// block read.

// bloomBitsPerKey trades space for accuracy. Ten bits per key gives roughly a
// 1% false-positive rate, the usual default.
const bloomBitsPerKey = 10

// bloomProbes is the number of bit positions each key sets, chosen as
// bitsPerKey * ln2 ≈ 10 * 0.693 ≈ 7, the value that minimizes the
// false-positive rate for a given number of bits.
const bloomProbes = 7

// bloomHash is deliberately a fixed, self-contained hash rather than anything
// from hash/maphash: the filter is written to disk and must hash identically
// in the process that reads it back, which a randomly seeded hash would not.
func bloomHash(data []byte) uint32 {
	const (
		seed = uint32(0xbc9f1d34)
		m    = uint32(0xc6a4a793)
	)
	h := seed ^ uint32(len(data))*m
	for ; len(data) >= 4; data = data[4:] {
		h += uint32(data[0]) | uint32(data[1])<<8 | uint32(data[2])<<16 | uint32(data[3])<<24
		h *= m
		h ^= h >> 16
	}
	switch len(data) {
	case 3:
		h += uint32(data[2]) << 16
		fallthrough
	case 2:
		h += uint32(data[1]) << 8
		fallthrough
	case 1:
		h += uint32(data[0])
		h *= m
		h ^= h >> 24
	}
	return h
}

type bloomBuilder struct {
	hashes []uint32
}

func (b *bloomBuilder) add(userKey []byte) {
	b.hashes = append(b.hashes, bloomHash(userKey))
}

func (b *bloomBuilder) empty() bool { return len(b.hashes) == 0 }

// finish lays out the bit array and appends the probe count as a trailing byte
// so the reader does not need to be told how the filter was built.
func (b *bloomBuilder) finish() []byte {
	k := uint8(bloomProbes)

	bits := len(b.hashes) * bloomBitsPerKey
	if bits < 64 {
		bits = 64 // tiny filters are disproportionately inaccurate
	}
	nbytes := (bits + 7) / 8
	bits = nbytes * 8

	out := make([]byte, nbytes+1)
	for _, h := range b.hashes {
		// Double hashing: derive every probe from one hash by rotating it,
		// which is as accurate as k independent hashes and far cheaper.
		delta := h>>17 | h<<15
		for j := uint8(0); j < k; j++ {
			pos := h % uint32(bits)
			out[pos/8] |= 1 << (pos % 8)
			h += delta
		}
	}
	out[nbytes] = k
	return out
}

// bloomMayContain reports whether the key might be present. False means it is
// definitely absent.
func bloomMayContain(filter, userKey []byte) bool {
	if len(filter) < 2 {
		return true // no usable filter; fall back to reading the table
	}
	nbytes := len(filter) - 1
	k := filter[nbytes]
	if k > 30 {
		return true // written by a newer format than we understand
	}
	bits := uint32(nbytes * 8)

	h := bloomHash(userKey)
	delta := h>>17 | h<<15
	for j := uint8(0); j < k; j++ {
		pos := h % bits
		if filter[pos/8]&(1<<(pos%8)) == 0 {
			return false
		}
		h += delta
	}
	return true
}
