package rdb

import (
	"fmt"
	"time"

	"github.com/tommy351/rdb-go/internal/convert"
)

// HashValue contains a key-value pair of a hash entry.
type HashValue struct {
	Index string
	Value string

	// FieldExpiry is the expiry of the field. It is nil when the field does not
	// have an expiry. This is different from DataKey.Expiry, which is the expiry
	// of the whole hash.
	FieldExpiry *time.Time
}

// HashHead contains the key and the length of a hash. It is returned when a hash
// is read first time.
type HashHead struct {
	DataKey
	Length int
}

// HashEntry is returned when a new hash entry is read.
type HashEntry struct {
	DataKey
	HashValue
	Length int
}

// HashData is returned when all entries in a hash are all read.
type HashData struct {
	DataKey
	Value map[string]string

	// FieldExpiry contains the expiry of fields. Fields without an expiry are not
	// included, and it is nil when none of the fields have an expiry.
	FieldExpiry map[string]time.Time
}

type hashValueReader struct{}

func (hashValueReader) ReadValue(r byteReader) (interface{}, error) {
	return readHashValue(r)
}

func readHashValue(r byteReader) (HashValue, error) {
	key, err := readString(r)
	if err != nil {
		return HashValue{}, fmt.Errorf("failed to read hash key: %w", err)
	}

	value, err := readString(r)
	if err != nil {
		return HashValue{}, fmt.Errorf("failed to read hash value: %w", err)
	}

	return HashValue{
		Index: key,
		Value: value,
	}, nil
}

// hashMetadataValueReader reads hash entries prefixed with their expiry.
type hashMetadataValueReader struct {
	// ExpiryBase is added to every non-zero expiry.
	ExpiryBase int64
}

func (h hashMetadataValueReader) ReadValue(r byteReader) (interface{}, error) {
	expiry, err := readLength64(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read hash field expiry: %w", err)
	}

	result, err := readHashValue(r)
	if err != nil {
		return nil, err
	}

	// 0 means that the field does not have an expiry
	if expiry != 0 {
		result.FieldExpiry = millisecondsTime(int64(expiry) + h.ExpiryBase)
	}

	return result, nil
}

type hashMapper struct{}

func (hashMapper) MapHead(head *collectionHead) (interface{}, error) {
	return &HashHead{
		DataKey: head.DataKey,
		Length:  head.Length,
	}, nil
}

func (hashMapper) MapEntry(element *collectionEntry) (interface{}, error) {
	return &HashEntry{
		DataKey:   element.DataKey,
		HashValue: element.Value.(HashValue),
		Length:    element.Length,
	}, nil
}

func (hashMapper) MapSlice(slice *collectionSlice) (interface{}, error) {
	data := &HashData{
		DataKey: slice.DataKey,
		Value:   make(map[string]string, len(slice.Value)),
	}

	for _, v := range slice.Value {
		v := v.(HashValue)
		data.Value[v.Index] = v.Value

		if v.FieldExpiry != nil {
			if data.FieldExpiry == nil {
				data.FieldExpiry = make(map[string]time.Time)
			}

			data.FieldExpiry[v.Index] = *v.FieldExpiry
		}
	}

	return data, nil
}

type hashZipListValueReader struct{}

func (hashZipListValueReader) ReadValue(r byteReader) (interface{}, error) {
	key, err := readZipListEntry(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read hash key from ziplist: %w", err)
	}

	value, err := readZipListEntry(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read hash value from ziplist: %w", err)
	}

	keyString, err := convert.String(key)
	if err != nil {
		return nil, fmt.Errorf("failed to convert hash key to string: %w", err)
	}

	valueString, err := convert.String(value)
	if err != nil {
		return nil, fmt.Errorf("failed to convert hash value to string: %w", err)
	}

	return HashValue{
		Index: keyString,
		Value: valueString,
	}, nil
}
