package rdb

import (
	"bytes"
	"errors"
	"io"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	headerSize = len("REDIS0000")

	// Fixtures larger than this are truncated at sampled offsets instead of every
	// offset, because each offset parses the fixture again.
	maxExhaustiveSize = 2048
)

// eofOpcodeOffset returns the offset of the EOF opcode in a dump file. Since RDB
// version 5, the opcode is followed by a 8-byte checksum.
func eofOpcodeOffset(buf []byte) int {
	offset := len(buf) - 1

	if version := string(buf[5:headerSize]); version >= "0005" {
		offset -= 8
	}

	Expect(buf[offset]).To(Equal(byte(opCodeEOF)), "EOF opcode offset")

	return offset
}

// truncatedLengths returns the lengths to truncate a dump file at. Every length
// from 0 to the EOF opcode (exclusive of the opcode) is returned for small files.
func truncatedLengths(buf []byte) []int {
	end := eofOpcodeOffset(buf)
	step := 1

	if len(buf) > maxExhaustiveSize {
		step = end / (maxExhaustiveSize / 2)
	}

	var result []int

	for n := 0; n <= end; n++ {
		// Always test the header and the end of the file
		if n%step == 0 || n <= headerSize*2 || n >= end-64 {
			result = append(result, n)
		}
	}

	return result
}

// isSkippedError returns true if an error is yielded for data which is skipped,
// so the parser continues with the next key.
func isSkippedError(err error) bool {
	_, ok := err.(UnsupportedDataTypeError)

	return ok
}

var _ = Describe("Truncated dump file", func() {
	rejectAll := func(*DataKey) bool { return false }
	rejectSome := func() func(*DataKey) bool {
		i := 0

		return func(*DataKey) bool {
			i++

			return i%2 == 0
		}
	}

	DescribeTable("should return io.ErrUnexpectedEOF", func(name string, newFilter func() func(*DataKey) bool) {
		buf := readFixture(name)
		newParser := func(n int) *Parser {
			parser := NewParser(bytes.NewReader(buf[:n]))

			if newFilter != nil {
				parser.KeyFilter = newFilter()
			}

			return parser
		}

		full := collect(newParser(len(buf)).All(), false)
		for _, t := range full {
			Expect(isSkippedError(t.Err) || t.Err == nil).To(BeTrue(), "full file error: %v", t.Err)
		}

		for _, n := range truncatedLengths(buf) {
			// All
			actual := collect(newParser(n).All(), false)
			Expect(actual).NotTo(BeEmpty(), "All with %d bytes", n)
			Expect(len(actual)).To(BeNumerically("<=", len(full)+1), "All with %d bytes", n)

			last := actual[len(actual)-1]
			Expect(last.Data).To(BeNil(), "All with %d bytes", n)
			Expect(last.Err).To(MatchError(io.ErrUnexpectedEOF), "All with %d bytes", n)

			for i, t := range actual[:len(actual)-1] {
				Expect(t).To(Equal(full[i]), "All with %d bytes", n)
			}

			// Next
			parser := newParser(n)

			for i := 0; ; i++ {
				data, err := parser.Next()
				if err == nil || isSkippedError(err) {
					Expect(i).To(BeNumerically("<", len(full)), "Next with %d bytes", n)
					Expect(token{data, err}).To(Equal(full[i]), "Next with %d bytes", n)

					continue
				}

				Expect(errors.Is(err, io.EOF)).To(BeFalse(), "Next with %d bytes: %v", n, err)
				Expect(err).To(MatchError(io.ErrUnexpectedEOF), "Next with %d bytes", n)

				break
			}
		}
	},
		EntryDescription("%[1]s"),
		// RDB 2-9
		Entry(nil, "parser_filters", nil),
		Entry(nil, "empty_database", nil),
		Entry(nil, "multiple_databases", nil),
		Entry(nil, "keys_with_expiry", nil),
		Entry(nil, "multi_keys_with_expiry", nil),
		Entry(nil, "integer_keys", nil),
		Entry(nil, "easily_compressible_string_key", nil),
		Entry(nil, "non_ascii_values", nil),
		Entry(nil, "big_values", nil),
		Entry(nil, "rdb_version_5_with_checksum", nil),
		Entry(nil, "rdb_version_8_with_64b_length_and_scores", nil),
		Entry(nil, "linkedlist", nil),
		Entry(nil, "ziplist_with_integers", nil),
		Entry(nil, "quicklist", nil),
		Entry(nil, "regular_set", nil),
		Entry(nil, "intset_64", nil),
		Entry(nil, "regular_sorted_set", nil),
		Entry(nil, "sorted_set_as_ziplist", nil),
		Entry(nil, "dictionary", nil),
		Entry(nil, "hash_as_ziplist", nil),
		Entry(nil, "zipmap_that_doesnt_compress", nil),
		Entry(nil, "zipmap_with_big_values", nil),
		Entry(nil, "redis_50_with_streams", nil),
		Entry(nil, "redis_60_with_module_aux", nil),
		Entry(nil, "bloom_filter", nil),

		// RDB 10-12
		Entry(nil, "redis_70_collections", nil),
		Entry(nil, "redis_70_function", nil),
		Entry(nil, "redis_72_stream", nil),
		Entry(nil, "redis_74_hash_expiry", nil),
		Entry(nil, "redis_84_collections", nil),
		Entry(nil, "redis_84_cluster", nil),

		// RDB 13-17
		Entry(nil, "redis_86_collections", nil),
		Entry(nil, "redis_86_stream", nil),
		Entry(nil, "redis_88_array", nil),
		Entry(nil, "redis_810_backlen", nil),
		Entry(nil, "redis_810_hash_template", nil),
		Entry(nil, "redis_812_collections", nil),
		Entry(nil, "redis_812_hash_expiry", nil),
		Entry(nil, "redis_812_set_expiry", nil),
		Entry(nil, "redis_812_array", nil),
		Entry(nil, "redis_812_bitmap", nil),
		Entry(nil, "redis_812_no_evict", nil),
		Entry(nil, "redis_812_stream", nil),

		// KeyFilter skips the data
		Entry("parser_filters with all keys filtered", "parser_filters", func() func(*DataKey) bool { return rejectAll }),
		Entry("parser_filters with some keys filtered", "parser_filters", rejectSome),
		Entry("bloom_parser_filters with all keys filtered", "bloom_parser_filters", func() func(*DataKey) bool { return rejectAll }),
		Entry("linkedlist with all keys filtered", "linkedlist", func() func(*DataKey) bool { return rejectAll }),
		Entry("regular_sorted_set with all keys filtered", "regular_sorted_set", func() func(*DataKey) bool { return rejectAll }),
		Entry("redis_50_with_streams with all keys filtered", "redis_50_with_streams", func() func(*DataKey) bool { return rejectAll }),
		Entry("redis_74_hash_expiry with all keys filtered", "redis_74_hash_expiry", func() func(*DataKey) bool { return rejectAll }),
		Entry("redis_84_collections with all keys filtered", "redis_84_collections", func() func(*DataKey) bool { return rejectAll }),
		Entry("redis_84_collections with some keys filtered", "redis_84_collections", rejectSome),
		Entry("redis_812_collections with all keys filtered", "redis_812_collections", func() func(*DataKey) bool { return rejectAll }),
		Entry("redis_812_hash_template with all keys filtered", "redis_812_hash_template", func() func(*DataKey) bool { return rejectAll }),
		Entry("redis_812_set_expiry with all keys filtered", "redis_812_set_expiry", func() func(*DataKey) bool { return rejectAll }),
		Entry("redis_812_array with all keys filtered", "redis_812_array", func() func(*DataKey) bool { return rejectAll }),
		Entry("redis_812_bitmap with all keys filtered", "redis_812_bitmap", func() func(*DataKey) bool { return rejectAll }),
		Entry("redis_812_stream with all keys filtered", "redis_812_stream", func() func(*DataKey) bool { return rejectAll }),
	)

	It("should return an error for an empty file", func() {
		tokens := collect(NewParser(bytes.NewReader(nil)).All(), false)
		Expect(tokens).To(HaveLen(1))
		Expect(tokens[0].Data).To(BeNil())
		Expect(tokens[0].Err).To(MatchError(io.ErrUnexpectedEOF))

		_, err := NewParser(bytes.NewReader(nil)).Next()
		Expect(err).To(MatchError(io.ErrUnexpectedEOF))
	})
})
