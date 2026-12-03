package rdb

import (
	"encoding/binary"
	"fmt"
	"io"
	"strconv"
	"time"
)

const (
	listPackHeaderSize = 6 // 32-bit total bytes + 16-bit number of elements
	listPackEnd        = 0xff

	// The number of elements is unknown when it does not fit in 16 bits. The
	// listpack must be scanned to count them.
	listPackUnknownLength = 0xffff
)

// listPackReader reads entries from a listpack. Like other byteReaders, it never
// returns io.EOF or a short read, because Parser handles io.EOF as the end of
// a collection and corrupted data would be ignored silently.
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
	backLenSize := listPackBackLenSize(size)

	if l.isCompactBackLen(size) {
		backLenSize--
	}

	size += backLenSize

	// At least one byte must be left for the end marker.
	if size >= len(l.data)-l.offset {
		return ListPackError{Offset: l.offset, Reason: "entry is truncated"}
	}

	l.offset += size

	return nil
}

// isCompactBackLen returns true if the backlen of the current entry is one byte
// shorter than usual. Redis 8.8 and 8.10 (RDB 14 and 15) write it when the size
// of the entry is at the boundaries in listPackBackLenSize. The first byte is
// 0x7f in this case, and it is always 0 in other versions, so checking the
// version is not required.
func (l *listPackReader) isCompactBackLen(size int) bool {
	switch size {
	case 16383, 2097151, 268435455:
		return size < len(l.data)-l.offset && l.data[l.offset+size] == 0x7f
	}

	return false
}

// Done returns true when all entries are read.
func (l *listPackReader) Done() bool {
	return l.data[l.offset] == listPackEnd
}

// ReadInt reads the next entry as an integer, which may be stored as a string.
func (l *listPackReader) ReadInt() (int64, error) {
	offset := l.offset

	data, value, err := l.readEntry()
	if err != nil || data == nil {
		return value, err
	}

	value, err = strconv.ParseInt(string(data), 10, 64)
	if err != nil {
		return 0, ListPackError{Offset: offset, Reason: "entry is not an integer"}
	}

	return value, nil
}

// ReadExpiry reads the next entry as an absolute expiry in milliseconds. It
// returns nil if the entry is 0, which means there is no expiry.
func (l *listPackReader) ReadExpiry() (*time.Time, error) {
	expiry, err := l.ReadInt()
	if err != nil || expiry == 0 {
		return nil, err
	}

	return millisecondsTime(expiry), nil
}

// ReadString reads the next entry. Integers are formatted as decimal strings.
func (l *listPackReader) ReadString() (string, error) {
	data, value, err := l.readEntry()
	if err != nil {
		return "", err
	}

	if data == nil {
		return strconv.FormatInt(value, 10), nil
	}

	return string(data), nil
}

// ReadStrings reads the next n entries. n must not be greater than the number of
// entries because it is used for allocating memory.
func (l *listPackReader) ReadStrings(n int) ([]string, error) {
	result := make([]string, n)

	for i := range result {
		value, err := l.ReadString()
		if err != nil {
			return nil, err
		}

		result[i] = value
	}

	return result, nil
}

// Skip skips the next n entries.
func (l *listPackReader) Skip(n int) error {
	for i := 0; i < n; i++ {
		if _, _, err := l.readEntry(); err != nil {
			return err
		}
	}

	return nil
}

// readEntry reads the next entry. The returned slice is nil if the entry is an
// integer, and it is never nil if the entry is a string.
func (l *listPackReader) readEntry() ([]byte, int64, error) {
	if l.Done() {
		return nil, 0, ListPackError{Offset: l.offset, Reason: "unexpected end"}
	}

	headerSize, dataSize, err := l.entrySize()
	if err != nil {
		return nil, 0, err
	}

	buf := l.data[l.offset:]

	if err := l.advance(headerSize, dataSize); err != nil {
		return nil, 0, err
	}

	first := buf[0]

	switch {
	case first&0x80 == 0:
		return nil, int64(first), nil
	case first&0xe0 == 0xc0:
		// Move the sign bit to the highest bit and shift it back to extend it.
		value := int16(uint16(first&0x1f)<<11|uint16(buf[1])<<3) >> 3

		return nil, int64(value), nil
	case first >= 0xf1:
		return nil, readListPackInt(buf[1:headerSize]), nil
	}

	return buf[headerSize : headerSize+dataSize], 0, nil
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

// readListPackData reads a string containing a listpack. The result must be used
// before reading more data from r, because the buffer may be reused.
func readListPackData(r byteReader) (*listPackReader, error) {
	data, err := readStringEncoding(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read listpack buffer: %w", err)
	}

	buf, err := newListPackReader(data)
	if err != nil {
		return nil, fmt.Errorf("failed to read listpack: %w", err)
	}

	return buf, nil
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
	buf, err := readListPackData(l.Reader)
	if err != nil {
		return nil, err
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
		if result.FieldExpiry, err = r.ReadExpiry(); err != nil {
			return nil, fmt.Errorf("failed to read hash field expiry from listpack: %w", err)
		}
	}

	return result, nil
}

// setExpiryListPackValueReader reads set members followed by their expiry.
type setExpiryListPackValueReader struct{}

func (setExpiryListPackValueReader) ReadValue(r *listPackReader) (interface{}, error) {
	value, err := r.ReadString()
	if err != nil {
		return nil, fmt.Errorf("failed to read set member from listpack: %w", err)
	}

	expiry, err := r.ReadExpiry()
	if err != nil {
		return nil, fmt.Errorf("failed to read set member expiry from listpack: %w", err)
	}

	return setMember{Value: value, Expiry: expiry}, nil
}
