package rdb

import (
	"encoding/binary"
	"fmt"
	"io"
	"strconv"
	"time"
)

const (
	streamIDSize = 16

	streamEntryDeleted    = 1 << 0
	streamEntrySameFields = 1 << 1
)

// StreamID is the ID of a stream entry.
type StreamID struct {
	Milliseconds uint64
	Sequence     uint64
}

// String returns the ID in the format used by Redis commands.
func (s StreamID) String() string {
	return strconv.FormatUint(s.Milliseconds, 10) + "-" + strconv.FormatUint(s.Sequence, 10)
}

// StreamField contains the name and the value of a field in a stream entry.
type StreamField struct {
	Name  string
	Value string
}

// StreamValue contains the ID and fields of a stream entry. Fields are in their
// original order, and their names may be duplicated.
type StreamValue struct {
	ID     StreamID
	Fields []StreamField
}

// StreamHead contains the key of a stream. It is returned when a stream is read
// first time. The length is not available because it is stored after entries.
type StreamHead struct {
	DataKey
}

// StreamEntry is returned when a new stream entry is read. Deleted entries are
// not returned.
type StreamEntry struct {
	DataKey
	StreamValue
	Index int
}

// StreamData is returned when all entries in a stream are all read. It does not
// contain the data of idempotent producers.
type StreamData struct {
	DataKey
	Value  []StreamValue
	LastID StreamID

	// FirstID, MaxDeletedID and EntriesAdded are added in Redis 7.0. In older
	// versions, FirstID is the ID of the first entry, MaxDeletedID is empty and
	// EntriesAdded is the number of entries.
	FirstID      StreamID
	MaxDeletedID StreamID
	EntriesAdded uint64

	Groups []StreamGroup
}

// StreamGroup is a consumer group of a stream.
type StreamGroup struct {
	Name   string
	LastID StreamID

	// EntriesRead is -1 when it is unknown. It is always unknown before
	// Redis 7.0.
	EntriesRead int64

	// Pending contains all pending entries in the group.
	Pending []StreamPendingEntry

	Consumers []StreamConsumer

	// Released contains IDs of pending entries released by XNACK. They don't
	// belong to any consumers.
	Released []StreamID
}

// StreamPendingEntry is an entry which is delivered but not acknowledged yet.
type StreamPendingEntry struct {
	ID            StreamID
	DeliveryTime  time.Time
	DeliveryCount uint64
}

// StreamConsumer is a consumer in a consumer group.
type StreamConsumer struct {
	Name     string
	SeenTime time.Time

	// ActiveTime is added in Redis 7.2, and it is the same as SeenTime in older
	// versions. It is nil when the consumer has never been active.
	ActiveTime *time.Time

	// Pending contains IDs of entries in StreamGroup.Pending which belong to the
	// consumer.
	Pending []StreamID
}

type streamIterator struct {
	DataKey  DataKey
	Reader   byteReader
	DataType byte

	initialized bool
	done        bool
	remaining   int
	node        *streamNode
	values      []StreamValue
}

func (s *streamIterator) Next() (interface{}, error) {
	if s.done {
		return nil, io.EOF
	}

	if !s.initialized {
		length, err := readLength(s.Reader)
		if err != nil {
			return nil, fmt.Errorf("failed to read stream listpacks length: %w", err)
		}

		s.initialized = true
		s.remaining = length

		return &StreamHead{DataKey: s.DataKey}, nil
	}

	for {
		if s.node == nil {
			if s.remaining == 0 {
				s.done = true

				return s.readData()
			}

			node, err := newStreamNode(s.Reader)
			if err != nil {
				return nil, err
			}

			s.node = node
			s.remaining--
		}

		if s.node.reader.Done() {
			s.node = nil

			continue
		}

		value, deleted, err := s.node.readEntry()
		if err != nil {
			return nil, fmt.Errorf("failed to read stream entry: %w", err)
		}

		if deleted {
			continue
		}

		entry := &StreamEntry{
			DataKey:     s.DataKey,
			StreamValue: value,
			Index:       len(s.values),
		}

		s.values = append(s.values, value)

		return entry, nil
	}
}

// readData reads the data after entries.
func (s *streamIterator) readData() (interface{}, error) {
	data := &StreamData{
		DataKey: s.DataKey,
		Value:   s.values,
	}

	if err := s.readMetadata(data); err != nil {
		return nil, err
	}

	groups, err := readLength(s.Reader)
	if err != nil {
		return nil, fmt.Errorf("failed to read stream groups length: %w", err)
	}

	for i := 0; i < groups; i++ {
		group, err := readStreamGroup(s.Reader, s.DataType)
		if err != nil {
			return nil, err
		}

		data.Groups = append(data.Groups, group)
	}

	if s.DataType >= typeStreamListPacks4 {
		if err := skipStreamProducers(s.Reader); err != nil {
			return nil, err
		}
	}

	return data, nil
}

func (s *streamIterator) readMetadata(data *StreamData) error {
	// length
	if err := skipLengths(s.Reader, 1); err != nil {
		return err
	}

	var err error

	if data.LastID, err = readStreamID(s.Reader); err != nil {
		return err
	}

	if s.DataType < typeStreamListPacks2 {
		data.EntriesAdded = uint64(len(s.values))

		if len(s.values) > 0 {
			data.FirstID = s.values[0].ID
		}

		return nil
	}

	if data.FirstID, err = readStreamID(s.Reader); err != nil {
		return err
	}

	if data.MaxDeletedID, err = readStreamID(s.Reader); err != nil {
		return err
	}

	if data.EntriesAdded, err = readLength64(s.Reader); err != nil {
		return fmt.Errorf("failed to read stream entries added: %w", err)
	}

	return nil
}

// streamNode reads entries from a listpack. It starts with a master entry, which
// contains field names shared by other entries:
//
//	count, deleted, number of fields, field names..., 0
//
// Other entries are encoded as below. Field names are omitted if they are the
// same as the master entry.
//
//	flags, ID, number of fields, (field name, value)..., number of elements
//	flags, ID, values..., number of elements
//
// IDs are relative to the master ID and have two elements.
type streamNode struct {
	masterID StreamID
	fields   []string
	reader   *listPackReader
}

func newStreamNode(r byteReader) (*streamNode, error) {
	buf, err := readStringEncoding(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read stream master ID: %w", err)
	}

	if len(buf) != streamIDSize {
		return nil, StreamIDLengthError{Length: len(buf)}
	}

	// The ID must be decoded before reading more data because buf may be reused
	// by the reader.
	node := &streamNode{masterID: decodeStreamID(buf)}

	if node.reader, err = readListPackData(r); err != nil {
		return nil, fmt.Errorf("failed to read stream listpack: %w", err)
	}

	if err := node.readMasterEntry(); err != nil {
		return nil, fmt.Errorf("failed to read stream master entry: %w", err)
	}

	return node, nil
}

func (s *streamNode) readMasterEntry() error {
	// The number of entries and deleted entries
	for i := 0; i < 2; i++ {
		if _, err := s.reader.ReadInt(); err != nil {
			return err
		}
	}

	length, err := s.readFieldsLength()
	if err != nil {
		return err
	}

	if s.fields, err = s.reader.ReadStrings(length); err != nil {
		return err
	}

	return s.readEnd(0)
}

// readEntry reads the next entry. The value is empty if the entry is deleted.
func (s *streamNode) readEntry() (value StreamValue, deleted bool, err error) {
	var header [3]int64

	for i := range header {
		if header[i], err = s.reader.ReadInt(); err != nil {
			return StreamValue{}, false, err
		}
	}

	flags := header[0]
	sameFields := flags&streamEntrySameFields != 0
	length := len(s.fields)

	// flags and ID
	elements := len(header) + length

	if !sameFields {
		if length, err = s.readFieldsLength(); err != nil {
			return StreamValue{}, false, err
		}

		// The number of fields, field names and values
		elements = len(header) + 1 + length*2
	}

	if flags&streamEntryDeleted != 0 {
		remaining := length

		if !sameFields {
			remaining *= 2
		}

		if err := s.reader.Skip(remaining); err != nil {
			return StreamValue{}, false, err
		}

		return StreamValue{}, true, s.readEnd(elements)
	}

	value = StreamValue{
		// Differences are stored as signed integers, but they are actually unsigned
		ID: StreamID{
			Milliseconds: s.masterID.Milliseconds + uint64(header[1]),
			Sequence:     s.masterID.Sequence + uint64(header[2]),
		},
		Fields: make([]StreamField, length),
	}

	for i := range value.Fields {
		field := &value.Fields[i]

		if sameFields {
			field.Name = s.fields[i]
		} else if field.Name, err = s.reader.ReadString(); err != nil {
			return StreamValue{}, false, err
		}

		if field.Value, err = s.reader.ReadString(); err != nil {
			return StreamValue{}, false, err
		}
	}

	if err := s.readEnd(elements); err != nil {
		return StreamValue{}, false, err
	}

	return value, false, nil
}

func (s *streamNode) readFieldsLength() (int, error) {
	offset := s.reader.offset

	length, err := s.reader.ReadInt()
	if err != nil {
		return 0, err
	}

	// Check the length before allocating memory
	if length < 0 || length > int64(s.reader.length) {
		return 0, ListPackError{Offset: offset, Reason: "invalid number of stream fields"}
	}

	return int(length), nil
}

// readEnd reads the last element of an entry, which is the number of preceding
// elements in the entry, or 0 in the master entry.
func (s *streamNode) readEnd(expected int) error {
	offset := s.reader.offset

	actual, err := s.reader.ReadInt()
	if err != nil {
		return err
	}

	if actual != int64(expected) {
		return ListPackError{Offset: offset, Reason: "invalid number of stream entry elements"}
	}

	return nil
}

func decodeStreamID(buf []byte) StreamID {
	return StreamID{
		Milliseconds: binary.BigEndian.Uint64(buf),
		Sequence:     binary.BigEndian.Uint64(buf[8:]),
	}
}

// readStreamID reads an ID stored as length-encoded integers.
func readStreamID(r byteReader) (StreamID, error) {
	ms, err := readLength64(r)
	if err != nil {
		return StreamID{}, fmt.Errorf("failed to read stream ID: %w", err)
	}

	seq, err := readLength64(r)
	if err != nil {
		return StreamID{}, fmt.Errorf("failed to read stream ID: %w", err)
	}

	return StreamID{Milliseconds: ms, Sequence: seq}, nil
}

// readRawStreamID reads an ID stored as big-endian integers.
func readRawStreamID(r byteReader) (StreamID, error) {
	buf, err := r.ReadBytes(streamIDSize)
	if err != nil {
		return StreamID{}, fmt.Errorf("failed to read raw stream ID: %w", err)
	}

	return decodeStreamID(buf), nil
}

func readRawStreamIDs(r byteReader) ([]StreamID, error) {
	length, err := readLength(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read stream IDs length: %w", err)
	}

	var ids []StreamID

	for i := 0; i < length; i++ {
		id, err := readRawStreamID(r)
		if err != nil {
			return nil, err
		}

		ids = append(ids, id)
	}

	return ids, nil
}

func readStreamGroup(r byteReader, dataType byte) (StreamGroup, error) {
	var err error

	group := StreamGroup{EntriesRead: -1}

	if group.Name, err = readString(r); err != nil {
		return group, fmt.Errorf("failed to read stream group name: %w", err)
	}

	if group.LastID, err = readStreamID(r); err != nil {
		return group, err
	}

	if dataType >= typeStreamListPacks2 {
		entriesRead, err := readLength64(r)
		if err != nil {
			return group, fmt.Errorf("failed to read stream group entries read: %w", err)
		}

		group.EntriesRead = int64(entriesRead)
	}

	if group.Pending, err = readStreamPendingEntries(r); err != nil {
		return group, err
	}

	consumers, err := readLength(r)
	if err != nil {
		return group, fmt.Errorf("failed to read stream consumers length: %w", err)
	}

	for i := 0; i < consumers; i++ {
		consumer, err := readStreamConsumer(r, dataType)
		if err != nil {
			return group, err
		}

		group.Consumers = append(group.Consumers, consumer)
	}

	if dataType >= typeStreamListPacks5 {
		if group.Released, err = readRawStreamIDs(r); err != nil {
			return group, err
		}
	}

	return group, nil
}

func readStreamPendingEntries(r byteReader) ([]StreamPendingEntry, error) {
	length, err := readLength(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read stream pending entries length: %w", err)
	}

	var entries []StreamPendingEntry

	for i := 0; i < length; i++ {
		id, err := readRawStreamID(r)
		if err != nil {
			return nil, err
		}

		deliveryTime, err := readInt64(r)
		if err != nil {
			return nil, fmt.Errorf("failed to read stream delivery time: %w", err)
		}

		deliveryCount, err := readLength64(r)
		if err != nil {
			return nil, fmt.Errorf("failed to read stream delivery count: %w", err)
		}

		entries = append(entries, StreamPendingEntry{
			ID:            id,
			DeliveryTime:  unixMilliseconds(deliveryTime),
			DeliveryCount: deliveryCount,
		})
	}

	return entries, nil
}

func readStreamConsumer(r byteReader, dataType byte) (StreamConsumer, error) {
	var consumer StreamConsumer

	name, err := readString(r)
	if err != nil {
		return consumer, fmt.Errorf("failed to read stream consumer name: %w", err)
	}

	seenTime, err := readMillisecondsTime(r)
	if err != nil {
		return consumer, fmt.Errorf("failed to read stream consumer seen time: %w", err)
	}

	consumer.Name = name
	consumer.SeenTime = *seenTime
	consumer.ActiveTime = seenTime

	if dataType >= typeStreamListPacks3 {
		activeTime, err := readInt64(r)
		if err != nil {
			return consumer, fmt.Errorf("failed to read stream consumer active time: %w", err)
		}

		// -1 means that the consumer has never been active
		if activeTime < 0 {
			consumer.ActiveTime = nil
		} else {
			consumer.ActiveTime = millisecondsTime(activeTime)
		}
	}

	if consumer.Pending, err = readRawStreamIDs(r); err != nil {
		return consumer, err
	}

	return consumer, nil
}
