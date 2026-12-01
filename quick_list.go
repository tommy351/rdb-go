package rdb

import (
	"fmt"
	"io"
)

const (
	quickListContainerPlain  = 1
	quickListContainerPacked = 2
)

type quickListIterator struct {
	DataKey DataKey
	Reader  byteReader
	Mapper  collectionMapper

	// ListPack is true when nodes are prefixed with the container type, and are
	// either a listpack or a plain string instead of a ziplist.
	ListPack bool

	initialized bool
	done        bool
	index       int
	length      int
	values      []interface{}
	iterator    iterator
}

func (q *quickListIterator) Next() (interface{}, error) {
	if q.done {
		return nil, io.EOF
	}

	if !q.initialized {
		length, err := readLength(q.Reader)
		if err != nil {
			return nil, fmt.Errorf("failed to read quicklist buffer: %w", err)
		}

		q.initialized = true
		q.length = length

		head, err := q.Mapper.MapHead(&collectionHead{
			DataKey: q.DataKey,
			Length:  length,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to map head in quicklist: %w", err)
		}

		return head, nil
	}

	if q.index == q.length {
		q.done = true

		slice, err := q.Mapper.MapSlice(&collectionSlice{
			DataKey: q.DataKey,
			Value:   q.values,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to map slice in quicklist: %w", err)
		}

		return slice, nil
	}

	if q.iterator != nil {
		return q.iterator.Next()
	}

	if q.ListPack {
		return q.readListPackNode()
	}

	q.iterator = &zipListIterator{
		DataKey:     q.DataKey,
		Reader:      q.Reader,
		ValueReader: listZipListValueReader{},
		Mapper:      q,
		ValueLength: 1,
	}

	return q.iterator.Next()
}

func (q *quickListIterator) readListPackNode() (interface{}, error) {
	container, err := readLength(q.Reader)
	if err != nil {
		return nil, fmt.Errorf("failed to read quicklist container: %w", err)
	}

	switch container {
	case quickListContainerPlain:
		return q.readPlainNode()
	case quickListContainerPacked:
		q.iterator = &listPackIterator{
			DataKey:       q.DataKey,
			Reader:        q.Reader,
			ValueReader:   stringListPackValueReader{},
			Mapper:        q,
			ValueLength:   1,
			DiscardValues: true,
		}

		return q.iterator.Next()
	}

	return nil, QuickListContainerError{Container: container}
}

func (q *quickListIterator) readPlainNode() (interface{}, error) {
	value, err := readString(q.Reader)
	if err != nil {
		return nil, fmt.Errorf("failed to read quicklist plain node: %w", err)
	}

	q.index++

	return q.MapEntry(&collectionEntry{
		DataKey: q.DataKey,
		Length:  1,
		Value:   value,
	})
}

func (q *quickListIterator) MapHead(head *collectionHead) (interface{}, error) {
	return nil, errContinueLoop
}

func (q *quickListIterator) MapEntry(entry *collectionEntry) (interface{}, error) {
	// The index of the entry is relative to the node, so it must be replaced with
	// the index in the whole list.
	entry.Index = len(q.values)

	mappedEntry, err := q.Mapper.MapEntry(entry)
	if err != nil {
		return nil, fmt.Errorf("failed to map entry in quicklist: %w", err)
	}

	q.values = append(q.values, entry.Value)

	return mappedEntry, nil
}

func (q *quickListIterator) MapSlice(slice *collectionSlice) (interface{}, error) {
	q.index++
	q.iterator = nil

	return nil, errContinueLoop
}
