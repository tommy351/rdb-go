package rdb

import (
	"fmt"
	"io"
)

// maxSeqPrealloc limits the memory allocated before values are read, because the
// length in a corrupted file may be very large.
const maxSeqPrealloc = 1024

type seqIterator struct {
	DataKey     DataKey
	Reader      byteReader
	ValueReader valueReader
	Mapper      collectionMapper

	// FixedLength is the number of values. It is read from Reader when it is nil.
	FixedLength *int

	length      int
	values      []interface{}
	initialized bool
	done        bool
}

func (s *seqIterator) Next() (interface{}, error) {
	if s.done {
		return nil, io.EOF
	}

	if !s.initialized {
		length, err := s.readLength()
		if err != nil {
			return nil, fmt.Errorf("failed to read seq length: %w", err)
		}

		s.initialized = true
		s.length = length

		if length < maxSeqPrealloc {
			s.values = make([]interface{}, 0, length)
		} else {
			s.values = make([]interface{}, 0, maxSeqPrealloc)
		}

		head, err := s.Mapper.MapHead(&collectionHead{
			DataKey: s.DataKey,
			Length:  length,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to map head in seq: %w", err)
		}

		return head, nil
	}

	if s.length == len(s.values) {
		s.done = true

		slice, err := s.Mapper.MapSlice(&collectionSlice{
			DataKey: s.DataKey,
			Value:   s.values,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to map slice in seq: %w", err)
		}

		return slice, nil
	}

	value, err := s.ValueReader.ReadValue(s.Reader)
	if err != nil {
		return nil, fmt.Errorf("failed to read value from seq: %w", err)
	}

	entry, err := s.Mapper.MapEntry(&collectionEntry{
		DataKey: s.DataKey,
		Index:   len(s.values),
		Length:  s.length,
		Value:   value,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to map entry in seq: %w", err)
	}

	s.values = append(s.values, value)

	return entry, nil
}

func (s *seqIterator) readLength() (int, error) {
	if s.FixedLength != nil {
		return *s.FixedLength, nil
	}

	return readLength(s.Reader)
}
