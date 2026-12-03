package rdb

import (
	"bytes"
	"io"
	"strconv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// headerSize is the size of the magic string followed by a 4-digit version.
var headerSize = len(magicString) + 4

const (
	// Fixtures larger than this are truncated at sampled offsets instead of every
	// offset, because each offset parses the fixture again.
	maxExhaustiveSize = 2048
	maxSamples        = 256

	// Sampled fixtures are still truncated at every offset this close to the
	// header and the EOF opcode.
	edgeBytes = 16
)

// eofOpcodeOffset returns the offset of the EOF opcode in a dump file. Since RDB
// version 5, the opcode is followed by a 8-byte checksum.
func eofOpcodeOffset(buf []byte) int {
	version, err := strconv.Atoi(string(buf[len(magicString):headerSize]))
	Expect(err).NotTo(HaveOccurred())

	offset := len(buf) - 1

	if version >= 5 {
		offset -= 8
	}

	Expect(buf[offset]).To(Equal(byte(opCodeEOF)), "EOF opcode offset")

	return offset
}

// truncatedLengths returns the lengths to truncate a dump file at, from 0 (an
// empty file) to the offset of the EOF opcode (a file without the opcode).
func truncatedLengths(buf []byte) []int {
	end := eofOpcodeOffset(buf)
	step := 1

	if len(buf) > maxExhaustiveSize {
		step = end / maxSamples
	}

	var result []int

	for n := 0; n <= end; n++ {
		if n%step == 0 || n < headerSize+edgeBytes || n > end-edgeBytes {
			result = append(result, n)
		}
	}

	return result
}

// rejectSome is a KeyFilter which only keeps keys of an even length.
func rejectSome(key *DataKey) bool {
	return len(key.Key)%2 == 0
}

func rejectAll(*DataKey) bool {
	return false
}

var _ = Describe("Truncated dump file", func() {
	entries := []TableEntry{}

	for _, name := range []string{
		// RDB 2-9
		"parser_filters", "empty_database", "multiple_databases", "keys_with_expiry",
		"multi_keys_with_expiry", "integer_keys", "easily_compressible_string_key",
		"non_ascii_values", "big_values", "rdb_version_5_with_checksum",
		"rdb_version_8_with_64b_length_and_scores", "linkedlist", "ziplist_with_integers",
		"quicklist", "regular_set", "intset_64", "regular_sorted_set", "sorted_set_as_ziplist",
		"dictionary", "hash_as_ziplist", "zipmap_that_doesnt_compress", "zipmap_with_big_values",
		"redis_50_with_streams", "redis_60_with_module_aux", "bloom_filter",

		// RDB 10-12
		"redis_70_collections", "redis_70_function", "redis_72_stream", "redis_74_hash_expiry",
		"redis_84_collections", "redis_84_cluster",

		// RDB 13-17
		"redis_86_collections", "redis_86_stream", "redis_88_array", "redis_810_backlen",
		"redis_810_hash_template", "redis_812_collections", "redis_812_hash_expiry",
		"redis_812_set_expiry", "redis_812_array", "redis_812_bitmap", "redis_812_no_evict",
		"redis_812_stream",
	} {
		entries = append(entries, Entry(name, name, nil))
	}

	// KeyFilter skips the data
	for _, name := range []string{
		"parser_filters", "bloom_parser_filters", "linkedlist", "regular_sorted_set",
		"redis_50_with_streams", "redis_74_hash_expiry", "redis_84_collections",
		"redis_812_collections", "redis_812_hash_template", "redis_812_set_expiry",
		"redis_812_array", "redis_812_bitmap", "redis_812_stream",
	} {
		entries = append(entries, Entry(name+" with all keys filtered", name, rejectAll))
	}

	for _, name := range []string{"parser_filters", "redis_84_collections"} {
		entries = append(entries, Entry(name+" with some keys filtered", name, rejectSome))
	}

	DescribeTable("should return io.ErrUnexpectedEOF", func(name string, filter func(*DataKey) bool) {
		buf := readFixture(name)
		newParser := func(n int) *Parser {
			parser := NewParser(bytes.NewReader(buf[:n]))
			parser.KeyFilter = filter

			return parser
		}

		full := collect(newParser(len(buf)).All(), false)

		for _, n := range truncatedLengths(buf) {
			// All yields the same tokens as the full file, then the error.
			actual := collect(newParser(n).All(), false)
			Expect(len(actual)).To(BeNumerically("<=", len(full)+1), "All with %d bytes", n)

			last := len(actual) - 1
			Expect(last).To(BeNumerically(">=", 0), "All with %d bytes", n)
			Expect(actual[last].Data).To(BeNil(), "All with %d bytes", n)
			Expect(actual[last].Err).To(MatchError(io.ErrUnexpectedEOF), "All with %d bytes", n)

			if last > 0 {
				Expect(actual[:last]).To(Equal(full[:last]), "All with %d bytes", n)
			}

			// Next returns the same tokens and errors, never io.EOF.
			parser := newParser(n)
			next := make([]token, len(actual))

			for i := range next {
				next[i].Data, next[i].Err = parser.Next()
			}

			Expect(next).To(Equal(actual), "Next with %d bytes", n)
			Expect(next[last].Err).NotTo(MatchError(io.EOF), "Next with %d bytes", n)
		}
	},
		entries,
	)
})
