package rdb

import (
	"bytes"
	"errors"
	"math"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Stream", func() {
	readStream := func(parser *Parser) *StreamData {
		var result *StreamData

		for _, data := range readAll(parser) {
			if stream, ok := data.(*StreamData); ok {
				result = stream
			}
		}

		return result
	}

	// makeStream returns a stream with one listpack and without groups. The master
	// ID is 5-9.
	makeStream := func(length byte, entries ...[]byte) []byte {
		lp := makeListPack(uint16(len(entries)), entries...)
		buf := []byte("\x0f\x01s\x01\x10\x00\x00\x00\x00\x00\x00\x00\x05\x00\x00\x00\x00\x00\x00\x00\x09")
		buf = append(buf, 0x40|byte(len(lp)>>8), byte(len(lp))) // 14-bit length
		buf = append(buf, lp...)

		return append(buf, length, 8, 0, 0)
	}

	integer := func(n byte) []byte { return []byte{n, 1} }
	str := func(s string) []byte { return append(append([]byte{0x80 | byte(len(s))}, s...), byte(len(s)+1)) }

	It("should format IDs", func() {
		Expect(StreamID{Milliseconds: 1, Sequence: math.MaxUint64}.String()).
			To(Equal("1-18446744073709551615"))
	})

	DescribeTable("should read groups", func(name string) {
		stream := readStream(NewParser(bytes.NewReader(readFixture(name))))
		lastID := StreamID{Milliseconds: 3, Sequence: math.MaxUint64}
		Expect(stream.Value).To(Equal([]StreamValue{
			{ID: StreamID{1, 1}, Fields: []StreamField{{"a", "1"}}},
			{ID: StreamID{2, 1}, Fields: []StreamField{{"b", "2"}}},
			{ID: lastID, Fields: []StreamField{{"c", "3"}}},
		}))
		Expect(stream.LastID).To(Equal(lastID))
		Expect(stream.FirstID).To(Equal(StreamID{1, 1}))
		Expect(stream.EntriesAdded).To(Equal(uint64(3)))
		Expect(stream.Groups).To(HaveLen(2))
		Expect(stream.Groups[0].Pending).To(HaveLen(3))
		Expect(stream.Groups[0].Consumers).To(HaveLen(2))
		Expect(stream.Groups[0].Consumers[0].Pending).To(Equal([]StreamID{{1, 1}}))
		Expect(stream.Groups[0].Consumers[1].Pending).To(Equal([]StreamID{{2, 1}, lastID}))
		Expect(stream.Groups[1].LastID).To(Equal(lastID))
	},
		EntryDescription("from %s"),
		Entry(nil, "redis_70_stream"),
		Entry(nil, "redis_72_stream"),
	)

	DescribeTable("should read released entries", func(name string) {
		stream := readStream(NewParser(bytes.NewReader(readFixture(name))))
		Expect(stream.Value).To(HaveLen(3))
		Expect(stream.Value[2].Fields).To(Equal([]StreamField{{"c", "5"}, {"c", "6"}}))
		Expect(stream.Groups).To(HaveLen(1))

		group := stream.Groups[0]
		Expect(group.Released).To(Equal([]StreamID{{1, 1}}))
		Expect(group.Pending).To(HaveLen(3))
		Expect(group.Consumers).To(HaveLen(2))
		Expect(group.Consumers[0].Pending).To(HaveLen(2))
		Expect(group.Consumers[0].ActiveTime).NotTo(BeNil())
		Expect(group.Consumers[1].Name).To(Equal("idle"))
		Expect(group.Consumers[1].ActiveTime).To(BeNil())
	},
		EntryDescription("from %s"),
		Entry(nil, "redis_88_stream"),
		Entry(nil, "redis_812_stream"),
	)

	It("should exclude deleted entries and support IDs smaller than the master ID", func() {
		data := makeStream(2,
			integer(2), integer(2), integer(1), str("a"), integer(0),
			// Deleted entry which uses the fields of the master entry
			integer(3), integer(0), integer(0), integer(1), integer(4),
			// Deleted entry with its own fields
			integer(1), integer(0), integer(1), integer(1), str("b"), str("c"), integer(6),
			// 6-0: the difference of the sequence is -9
			integer(2), integer(1), []byte{0xdf, 0xf7, 2}, integer(2), integer(4),
			// 7-9 with its own fields
			integer(0), integer(2), integer(0), integer(2),
			str("b"), integer(3), str("b"), integer(4), integer(8),
		)
		expected := []StreamValue{
			{ID: StreamID{6, 0}, Fields: []StreamField{{"a", "2"}}},
			{ID: StreamID{7, 9}, Fields: []StreamField{{"b", "3"}, {"b", "4"}}},
		}
		result := readAll(NewParser(makeDump(9, data)))
		key := DataKey{Database: -1, Key: "s"}

		Expect(result).To(HaveLen(5))
		Expect(result[:4]).To(Equal([]interface{}{
			&StreamHead{DataKey: key},
			&StreamEntry{DataKey: key, StreamValue: expected[0], Index: 0},
			&StreamEntry{DataKey: key, StreamValue: expected[1], Index: 1},
			&StreamData{
				DataKey:      key,
				Value:        expected,
				LastID:       StreamID{8, 0},
				FirstID:      StreamID{6, 0},
				EntriesAdded: 2,
			},
		}))
	})

	It("should read empty streams and groups in Redis 5", func() {
		data := []byte("\x0f\x01s\x00\x00\x08\x09" + // last ID
			"\x01\x01g\x01\x02" + // group, last ID
			"\x00" + // pending entries
			"\x01\x01c\xe8\x03\x00\x00\x00\x00\x00\x00\x00") // consumer
		seenTime := time.Unix(1, 0).UTC()
		stream := readStream(NewParser(makeDump(9, data)))
		Expect(stream).To(Equal(&StreamData{
			DataKey: DataKey{Database: -1, Key: "s"},
			LastID:  StreamID{8, 9},
			Groups: []StreamGroup{{
				Name:        "g",
				LastID:      StreamID{1, 2},
				EntriesRead: -1,
				Consumers:   []StreamConsumer{{Name: "c", SeenTime: seenTime, ActiveTime: &seenTime}},
			}},
		}))
	})

	It("should return an error when listpacks are invalid", func() {
		for _, data := range [][]byte{
			makeStream(0),           // no master entry
			makeStream(0, str("a")), // the number of entries is not an integer
			makeStream(0, integer(1), integer(0), integer(9)),             // too many fields
			makeStream(0, integer(1), integer(0), []byte{0xdf, 0xff, 2}),  // negative number of fields
			makeStream(0, integer(1), integer(0), integer(0), integer(1)), // invalid end of the master entry
			// truncated entry
			makeStream(0, integer(1), integer(0), integer(0), integer(0), integer(2)),
			// invalid end of the entry
			makeStream(0, integer(1), integer(0), integer(0), integer(0),
				integer(2), integer(0), integer(0), integer(4)),
		} {
			parser := NewParser(makeDump(9, data))
			_, err := parser.Next()
			Expect(err).NotTo(HaveOccurred())
			_, err = parser.Next()
			Expect(errors.As(err, &ListPackError{})).To(BeTrue())
		}
	})

	It("should return an error when the length of the master ID is invalid", func() {
		parser := NewParser(makeDump(9, []byte("\x0f\x01s\x01\x0f"+strings.Repeat("x", 15))))
		_, err := parser.Next()
		Expect(err).NotTo(HaveOccurred())
		_, err = parser.Next()
		Expect(errors.As(err, &StreamIDLengthError{})).To(BeTrue())
	})
})
