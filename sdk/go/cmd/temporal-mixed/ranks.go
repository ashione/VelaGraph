package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/bits"
	"os"
)

// One scratch file per stream. Each nonempty metric window occupies one
// contiguous range linking back to the preceding range for that metric.
// RAM is independent of the number of windows. The caller serializes access.
type rankStore struct {
	file    *os.File
	end     int64
	columns [32]rankColumn
	buf     []byte
	bins    *[3][1 << 16]int
}

type rankColumn struct {
	tail      rankChunk
	n         int
	low, high uint64
}

type rankChunk struct {
	offset int64
	size   int
}

// Two little-endian uint64s for the link, delta varints, then CRC32 of
// the link and data. A zero length ends the chain.
const rankHeader = 16
const rankChecksum = 4

// Flipping the sign bit maps signed order to unsigned order. Subtracting
// successive keys works even for the jump from MinInt64 to MaxInt64.
const rankSign uint64 = 1 << 63

func (s *rankStore) add(metric int, sorted []int64) error {
	if metric < 0 || metric >= len(s.columns) {
		return fmt.Errorf("invalid rank metric %d", metric)
	}
	if len(sorted) == 0 {
		return nil
	}
	c := &s.columns[metric]
	s.buf = binary.LittleEndian.AppendUint64(s.buf[:0], uint64(c.tail.offset))
	s.buf = binary.LittleEndian.AppendUint64(s.buf, uint64(c.tail.size))
	var prev uint64
	for _, v := range sorted {
		key := uint64(v) ^ rankSign
		if key < prev {
			return fmt.Errorf("unsorted window for rank metric %d", metric)
		}
		s.buf = binary.AppendUvarint(s.buf, key-prev)
		prev = key
	}
	if s.file == nil {
		f, err := os.CreateTemp(".", ".temporal-ranks-*")
		if err != nil {
			return err
		}
		s.file = f
	}
	s.buf = binary.LittleEndian.AppendUint32(s.buf, crc32.ChecksumIEEE(s.buf))
	if _, err := s.file.WriteAt(s.buf, s.end); err != nil {
		return err
	}
	c.tail = rankChunk{s.end, len(s.buf)}
	s.end += int64(len(s.buf))
	first := uint64(sorted[0]) ^ rankSign
	if c.n == 0 || first < c.low {
		c.low = first
	}
	c.high = max(c.high, prev)
	c.n += len(sorted)
	return nil
}

func (s *rankStore) readChunk(chunk rankChunk) ([]byte, rankChunk, error) {
	b := s.buf[:chunk.size]
	if _, err := s.file.ReadAt(b, chunk.offset); err != nil {
		return nil, rankChunk{}, err
	}
	data := b[:len(b)-rankChecksum]
	if crc32.ChecksumIEEE(data) != binary.LittleEndian.Uint32(b[len(data):]) {
		return nil, rankChunk{}, errors.New("rank window checksum mismatch")
	}
	prev := rankChunk{
		offset: int64(binary.LittleEndian.Uint64(data)),
		size:   int(binary.LittleEndian.Uint64(data[8:])),
	}
	// Each predecessor must fit in the scratch buffer and end at or
	// before this chunk. Reject invalid links before following them.
	if prev != (rankChunk{}) && (prev.size <= rankHeader+rankChecksum || prev.size > cap(s.buf) ||
		prev.offset < 0 || prev.offset > chunk.offset-int64(prev.size)) {
		return nil, rankChunk{}, errors.New("invalid rank window link")
	}
	return data[rankHeader:], prev, nil
}

// Count the next 16 bits for each distinct prefix in one scan. Equal
// prefixes share the first matching histogram until their ranks diverge.
func (s *rankStore) countDigit(c *rankColumn, prefix [3]uint64, shift int) error {
	for i, p := range prefix {
		if i == 0 || p != prefix[i-1] {
			clear(s.bins[i][:])
		}
	}
	total := 0
	for chunk := c.tail; chunk.size != 0; {
		b, prev, err := s.readChunk(chunk)
		if err != nil {
			return err
		}
		chunk = prev
		var key uint64
		for len(b) > 0 {
			total++
			delta, n := binary.Uvarint(b)
			if n <= 0 || delta > ^key {
				return errors.New("invalid rank window delta")
			}
			b = b[n:]
			key += delta
			digit := uint16(key >> shift)
			switch key >> (shift + 16) {
			case prefix[0]:
				s.bins[0][digit]++
			case prefix[1]:
				s.bins[1][digit]++
			case prefix[2]:
				s.bins[2][digit]++
			}
		}
	}
	if total != c.n {
		return errors.New("invalid rank sample count")
	}
	return nil
}

// Select the three nearest ranks across all samples, skipping digits
// common to every key. At most four passes are needed, each using the
// same largest-window byte buffer and three fixed histograms.
func (s *rankStore) finish(metric int) (*quantiles, error) {
	if metric < 0 || metric >= len(s.columns) {
		return nil, fmt.Errorf("invalid rank metric %d", metric)
	}
	c := &s.columns[metric]
	if c.n == 0 {
		return nil, nil
	}
	if s.bins == nil {
		s.bins = new([3][1 << 16]int)
	}
	rank := func(p int64) int { return int((int64(c.n)*p + 99) / 100) }
	remaining := [3]int{rank(50), rank(95), rank(99)}
	shift := max(0, bits.Len64(c.low^c.high)-1) / 16 * 16
	common := c.low >> (shift + 16)
	prefix := [3]uint64{common, common, common}
	for ; shift >= 0; shift -= 16 {
		if err := s.countDigit(c, prefix, shift); err != nil {
			return nil, err
		}
		var next [3]uint64
		row := 0
		for i, p := range prefix {
			if p != prefix[row] {
				row = i
			}
			for digit, count := range s.bins[row][:] {
				if remaining[i] <= count {
					next[i] = p<<16 | uint64(digit)
					break
				}
				remaining[i] -= count
			}
		}
		prefix = next
	}
	return &quantiles{
		N:   c.n,
		P50: int64(prefix[0] ^ rankSign),
		P95: int64(prefix[1] ^ rankSign),
		P99: int64(prefix[2] ^ rankSign),
	}, nil
}

func (s *rankStore) close() error {
	f := s.file
	*s = rankStore{}
	if f == nil {
		return nil
	}
	return errors.Join(f.Close(), os.Remove(f.Name()))
}
