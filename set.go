package rdb

import (
	"fmt"
	"time"

	"github.com/tommy351/rdb-go/internal/convert"
)

// SetHead contains the key and the length of a set. It is returned when a set
// is read first time.
type SetHead struct {
	DataKey
	Length int
}

// SetEntry is returned when a new set entry is read.
type SetEntry struct {
	DataKey
	Index  int
	Length int
	Value  string

	// MemberExpiry is the expiry of the member. It is nil when the member does not
	// have an expiry. This is different from DataKey.Expiry, which is the expiry
	// of the whole set.
	MemberExpiry *time.Time
}

// SetData is returned when all entries in a set are all read.
type SetData struct {
	DataKey
	Value []string

	// MemberExpiry contains the expiry of members. Members without an expiry are
	// not included, and it is nil when none of the members have an expiry.
	MemberExpiry map[string]time.Time
}

// setMember is a member of sets which support member expiry. Members of other
// sets are strings or integers.
type setMember struct {
	Value  string
	Expiry *time.Time
}

func newSetMember(value interface{}) (setMember, error) {
	if member, ok := value.(setMember); ok {
		return member, nil
	}

	s, err := convert.String(value)
	if err != nil {
		return setMember{}, fmt.Errorf("failed to convert set value to string: %w", err)
	}

	return setMember{Value: s}, nil
}

// setMetadataValueReader reads set members prefixed with their expiry.
type setMetadataValueReader struct {
	// ExpiryBase is added to every non-zero expiry.
	ExpiryBase int64
}

func (s setMetadataValueReader) ReadValue(r byteReader) (interface{}, error) {
	expiry, err := readRelativeExpiry(r, s.ExpiryBase)
	if err != nil {
		return nil, fmt.Errorf("failed to read set member expiry: %w", err)
	}

	value, err := readString(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read set member: %w", err)
	}

	return setMember{Value: value, Expiry: expiry}, nil
}

type setMapper struct{}

func (setMapper) MapHead(head *collectionHead) (interface{}, error) {
	return &SetHead{
		DataKey: head.DataKey,
		Length:  head.Length,
	}, nil
}

func (setMapper) MapEntry(element *collectionEntry) (interface{}, error) {
	member, err := newSetMember(element.Value)
	if err != nil {
		return nil, err
	}

	return &SetEntry{
		DataKey:      element.DataKey,
		Index:        element.Index,
		Length:       element.Length,
		Value:        member.Value,
		MemberExpiry: member.Expiry,
	}, nil
}

func (setMapper) MapSlice(slice *collectionSlice) (interface{}, error) {
	data := &SetData{
		DataKey: slice.DataKey,
		Value:   make([]string, len(slice.Value)),
	}

	for i, v := range slice.Value {
		member, err := newSetMember(v)
		if err != nil {
			return nil, err
		}

		data.Value[i] = member.Value
		data.MemberExpiry = addExpiry(data.MemberExpiry, member.Value, member.Expiry)
	}

	return data, nil
}
