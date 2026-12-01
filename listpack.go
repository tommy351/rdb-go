package rdb

import (
	"encoding/binary"
	"fmt"
	"io"
	"strconv"
)

const (
	listPackHeaderSize = 6 // 32-bit total bytes + 16-bit number of elements
	listPackEnd        = 0xff

	// The number of elements is unknown when it does not fit in 16 bits. The
	// listpack must be scanned to count them.
	listPackUnknownLength = 0xffff
)

// listPackReader reads entries from a listpack. Unlike sliceReader, it never
// returns io.EOF or a short read, because Parser handles io.EOF as the end of
// a dump file and corrupted data would be ignored silently.
type listPackReader struct {
	data   []byte
	offset int
	length int
}

// newListPackReader verifies the structure of a listpack and counts its entries.
func newListPackReader(data []byte) (*listPackReader, error) {
	if len(data) < listPackHeaderSize+1 {
		return nil, ListPackError{Offset: 0, Reason: "data is too short"}
	}

	if total := binary.LittleEndian.Uint32(data); uint64(total) != uint64(len(data)) {
		return nil, ListPackError{Offset: 0, Reason: "total bytes mismatch"}
	}

	r := &listPackReader{data: data, offset: listPackHeaderSize}

	for data[r.offset] != listPackEnd {
		headerSize, dataSize, err := r.entrySize()
		if err != nil {
			return nil, err
		}

		if err := r.advance(headerSize, dataSize); err != nil {
			return nil, err
		}

		r.length++
	}

	if r.offset != len(data)-1 {
		return nil, ListPackError{Offset: r.offset, Reason: "unexpected end"}
	}

	expected := int(binary.LittleEndian.Uint16(data[4:]))
	if expected != listPackUnknownLength && expected != r.length {
		return nil, ListPackError{Offset: 4, Reason: "number of elements mismatch"}
	}

	r.offset = listPackHeaderSize

	return r, nil
}

// entrySize returns the size of the encoding header and the size of the string
// data of the current entry. Integers are stored in the encoding header.
func (l *listPackReader) entrySize() (int, int, error) {
	buf := l.data[l.offset:]
	first := buf[0]

	switch {
	case first&0x80 == 0: // 7-bit unsigned integer
		return 1, 0, nil
	case first&0xc0 == 0x80: // String with 6-bit length
		return 1, int(first & 0x3f), nil
	case first&0xe0 == 0xc0: // 13-bit integer
		return 2, 0, nil
	case first&0xf0 == 0xe0: // String with 12-bit length
		if len(buf) < 2 {
			return 0, 0, ListPackError{Offset: l.offset, Reason: "entry is truncated"}
		}

		return 2, int(first&0x0f)<<8 | int(buf[1]), nil
	}

	switch first {
	case 0xf0: // String with 32-bit length
		if len(buf) < 5 {
			return 0, 0, ListPackError{Offset: l.offset, Reason: "entry is truncated"}
		}

		size := binary.LittleEndian.Uint32(buf[1:])
		if uint64(size) > uint64(len(buf)) {
			return 0, 0, ListPackError{Offset: l.offset, Reason: "entry is truncated"}
		}

		return 5, int(size), nil
	case 0xf1: // 16-bit integer
		return 3, 0, nil
	case 0xf2: // 24-bit integer
		return 4, 0, nil
	case 0xf3: // 32-bit integer
		return 5, 0, nil
	case 0xf4: // 64-bit integer
		return 9, 0, nil
	}

	return 0, 0, ListPackError{Offset: l.offset, Reason: fmt.Sprintf("invalid encoding %d", first)}
}

// advance moves to the next entry.
func (l *listPackReader) advance(headerSize, dataSize int) error {
	size := headerSize + dataSize
	size += listPackBackLenSize(size)

	// At least one byte must be left for the end marker.
	if size >= len(l.data)-l.offset {
		return ListPackError{Offset: l.offset, Reason: "entry is truncated"}
	}

	l.offset += size

	return nil
}

// ReadString reads the next entry. Integers are formatted as decimal strings.
func (l *listPackReader) ReadString() (string, error) {
	if l.data[l.offset] == listPackEnd {
		return "", ListPackError{Offset: l.offset, Reason: "unexpected end"}
	}

	headerSize, dataSize, err := l.entrySize()
	if err != nil {
		return "", err
	}

	buf := l.data[l.offset:]

	if err := l.advance(headerSize, dataSize); err != nil {
		return "", err
	}

	first := buf[0]

	switch {
	case first&0x80 == 0:
		return strconv.Itoa(int(first)), nil
	case first&0xe0 == 0xc0:
		// Move the sign bit to the highest bit and shift it back to extend it.
		value := int16(uint16(first&0x1f)<<11|uint16(buf[1])<<3) >> 3

		return strconv.FormatInt(int64(value), 10), nil
	case first >= 0xf1:
		return strconv.FormatInt(readListPackInt(buf[1:headerSize]), 10), nil
	}

	return string(buf[headerSize : headerSize+dataSize]), nil
}

// readListPackInt decodes a little-endian signed integer.
func readListPackInt(buf []byte) int64 {
	var value uint64

	for i, b := range buf {
		value |= uint64(b) << (8 * uint(i))
	}

	shift := 64 - 8*uint(len(buf))

	return int64(value<<shift) >> shift
}

// listPackBackLenSize returns the size of the backlen, which is used by Redis
// for traversing a listpack backward. The boundaries are not powers of 2
// because it is how Redis encodes it.
func listPackBackLenSize(size int) int {
	switch {
	case size <= 127:
		return 1
	case size < 16383:
		return 2
	case size < 2097151:
		return 3
	case size < 268435455:
		return 4
	}

	return 5
}

type listPackValueReader interface {
	ReadValue(r *listPackReader) (interface{}, error)
}

type listPackIterator struct {
	DataKey     DataKey
	Reader      byteReader
	ValueReader listPackValueReader
	Mapper      collectionMapper
	ValueLength int

	// DiscardValues is true when Mapper does not use the values in MapSlice.
	DiscardValues bool

	done   bool
	buf    *listPackReader
	index  int
	length int
	values []interface{}
}

func (l *listPackIterator) Next() (interface{}, error) {
	if l.done {
		return nil, io.EOF
	}

	if l.buf == nil {
		return l.readHead()
	}

	if l.index == l.length {
		l.done = true
		l.buf = nil

		slice, err := l.Mapper.MapSlice(&collectionSlice{
			DataKey: l.DataKey,
			Value:   l.values,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to map slice in listpack: %w", err)
		}

		return slice, nil
	}

	value, err := l.ValueReader.ReadValue(l.buf)
	if err != nil {
		return nil, fmt.Errorf("failed to read value from listpack: %w", err)
	}

	entry, err := l.Mapper.MapEntry(&collectionEntry{
		DataKey: l.DataKey,
		Index:   l.index,
		Length:  l.length,
		Value:   value,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to map entry in listpack: %w", err)
	}

	l.index++

	if !l.DiscardValues {
		l.values = append(l.values, value)
	}

	return entry, nil
}

func (l *listPackIterator) readHead() (interface{}, error) {
	data, err := readStringEncoding(l.Reader)
	if err != nil {
		return nil, fmt.Errorf("failed to read listpack buffer: %w", err)
	}

	buf, err := newListPackReader(data)
	if err != nil {
		return nil, fmt.Errorf("failed to read listpack: %w", err)
	}

	if buf.length%l.ValueLength != 0 {
		return nil, ListPackLengthError{
			Length:      buf.length,
			ValueLength: l.ValueLength,
		}
	}

	l.buf = buf
	l.length = buf.length / l.ValueLength

	if !l.DiscardValues {
		l.values = make([]interface{}, 0, l.length)
	}

	head, err := l.Mapper.MapHead(&collectionHead{
		DataKey: l.DataKey,
		Length:  l.length,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to map head in listpack: %w", err)
	}

	return head, nil
}

type stringListPackValueReader struct{}

func (stringListPackValueReader) ReadValue(r *listPackReader) (interface{}, error) {
	return r.ReadString()
}

type sortedSetListPackValueReader struct{}

func (sortedSetListPackValueReader) ReadValue(r *listPackReader) (interface{}, error) {
	value, err := r.ReadString()
	if err != nil {
		return nil, fmt.Errorf("failed to read zset value from listpack: %w", err)
	}

	scoreString, err := r.ReadString()
	if err != nil {
		return nil, fmt.Errorf("failed to read zset score from listpack: %w", err)
	}

	score, err := strconv.ParseFloat(scoreString, 64)
	if err != nil {
		return nil, fmt.Errorf("failed to convert zset score to float64: %w", err)
	}

	return SortedSetValue{
		Value: value,
		Score: score,
	}, nil
}

type hashListPackValueReader struct {
	// WithExpiry is true when each field-value pair is followed by the absolute
	// expiry of the field in milliseconds.
	WithExpiry bool
}

func (h hashListPackValueReader) ReadValue(r *listPackReader) (interface{}, error) {
	key, err := r.ReadString()
	if err != nil {
		return nil, fmt.Errorf("failed to read hash key from listpack: %w", err)
	}

	value, err := r.ReadString()
	if err != nil {
		return nil, fmt.Errorf("failed to read hash value from listpack: %w", err)
	}

	result := HashValue{
		Index: key,
		Value: value,
	}

	if h.WithExpiry {
		s, err := r.ReadString()
		if err != nil {
			return nil, fmt.Errorf("failed to read hash field expiry from listpack: %w", err)
		}

		expiry, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("failed to parse hash field expiry: %w", err)
		}

		// 0 means that the field does not have an expiry
		if expiry != 0 {
			result.FieldExpiry = millisecondsTime(expiry)
		}
	}

	return result, nil
}
