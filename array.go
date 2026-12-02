package rdb

import (
	"fmt"
	"strconv"
	"strings"
)

const (
	arrayValueString      = 0
	arrayValueInt         = 1
	arrayValueFloat       = 2
	arrayValueSmallString = 3
)

// ArrayValue contains the index and the value of an array element.
type ArrayValue struct {
	Index uint64
	Value string
}

// ArrayHead contains the key and the length of an array. It is returned when an
// array is read first time. Length is the number of elements. Arrays may be
// sparse, so it is not related to the indexes.
type ArrayHead struct {
	DataKey
	Length int
}

// ArrayEntry is returned when a new array element is read.
type ArrayEntry struct {
	DataKey
	ArrayValue
	Length int
}

// ArrayData is returned when all elements in an array are all read.
type ArrayData struct {
	DataKey

	// Value contains elements sorted by their index.
	Value []ArrayValue

	// InsertIndex is the index before the one used by the next ARINSERT. It is nil
	// when the next index is 0.
	InsertIndex *uint64
}

type arrayMapper struct {
	InsertIndex *uint64
}

func (arrayMapper) MapHead(head *collectionHead) (interface{}, error) {
	return &ArrayHead{
		DataKey: head.DataKey,
		Length:  head.Length,
	}, nil
}

func (arrayMapper) MapEntry(element *collectionEntry) (interface{}, error) {
	return &ArrayEntry{
		DataKey:    element.DataKey,
		ArrayValue: element.Value.(ArrayValue),
		Length:     element.Length,
	}, nil
}

func (a arrayMapper) MapSlice(slice *collectionSlice) (interface{}, error) {
	data := &ArrayData{
		DataKey:     slice.DataKey,
		Value:       make([]ArrayValue, len(slice.Value)),
		InsertIndex: a.InsertIndex,
	}

	for i, v := range slice.Value {
		data.Value[i] = v.(ArrayValue)
	}

	return data, nil
}

// readArrayHeader returns the number of elements and the insert index.
func readArrayHeader(r byteReader) (int, *uint64, error) {
	length, err := readLength(r)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to read array length: %w", err)
	}

	hasInsertIndex, err := readLength(r)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to read array insert index flag: %w", err)
	}

	switch hasInsertIndex {
	case 0:
		return length, nil, nil

	case 1:
		index, err := readLength64(r)
		if err != nil {
			return 0, nil, fmt.Errorf("failed to read array insert index: %w", err)
		}

		return length, &index, nil
	}

	return 0, nil, ArrayInsertIndexFlagError{Flag: hasInsertIndex}
}

type arrayValueReader struct{}

func (arrayValueReader) ReadValue(r byteReader) (interface{}, error) {
	index, err := readLength64(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read array index: %w", err)
	}

	value, err := readArrayValue(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read array value: %w", err)
	}

	return ArrayValue{
		Index: index,
		Value: value,
	}, nil
}

func readArrayValue(r byteReader) (string, error) {
	valueType, err := readLength(r)
	if err != nil {
		return "", err
	}

	switch valueType {
	case arrayValueString, arrayValueSmallString:
		return readString(r)

	case arrayValueInt:
		value, err := readInt64(r)
		if err != nil {
			return "", err
		}

		return strconv.FormatInt(value, 10), nil

	case arrayValueFloat:
		value, err := readBinaryDouble(r)
		if err != nil {
			return "", err
		}

		return formatArrayFloat(value), nil
	}

	return "", ArrayValueTypeError{Type: valueType}
}

// formatArrayFloat restores the string which was set by the user. Redis only
// stores a string as a float if it has a decimal point, does not have an
// exponent, and can be restored from the float.
func formatArrayFloat(value float64) string {
	s := strconv.FormatFloat(value, 'f', -1, 64)

	if !strings.Contains(s, ".") {
		s += ".0"
	}

	return s
}

func skipArray(r byteReader) error {
	length, _, err := readArrayHeader(r)
	if err != nil {
		return err
	}

	for i := 0; i < length; i++ {
		// index
		if err := skipLengths(r, 1); err != nil {
			return err
		}

		valueType, err := readLength(r)
		if err != nil {
			return fmt.Errorf("failed to read array value type: %w", err)
		}

		switch valueType {
		case arrayValueString, arrayValueSmallString:
			err = skipString(r)
		case arrayValueInt, arrayValueFloat:
			err = skipBytes(r, 8)
		default:
			err = ArrayValueTypeError{Type: valueType}
		}

		if err != nil {
			return err
		}
	}

	return nil
}
