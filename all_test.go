package rdb

import (
	"bytes"
	"errors"
	"io"
	"iter"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

type token struct {
	Data interface{}
	Err  error
}

// collect returns the tokens of seq, stopping after the first error if
// stopOnError is true.
func collect(seq iter.Seq2[interface{}, error], stopOnError bool) []token {
	var result []token

	for data, err := range seq {
		result = append(result, token{data, err})

		if err != nil && stopOnError {
			break
		}
	}

	return result
}

// collectNext returns the tokens read by Next, stopping after the first error.
func collectNext(parser *Parser) []token {
	var result []token

	for {
		data, err := parser.Next()
		if errors.Is(err, io.EOF) {
			return result
		}

		result = append(result, token{data, err})

		if err != nil {
			return result
		}
	}
}

var _ = Describe("Parser.All", func() {
	sentinel := token{Data: sentinelData}

	It("should return the same tokens as Next", func() {
		paths, err := filepath.Glob(fixturePath("*"))
		Expect(err).NotTo(HaveOccurred())
		Expect(paths).NotTo(BeEmpty())

		for _, path := range paths {
			name := strings.TrimSuffix(filepath.Base(path), ".rdb")
			buf := readFixture(name)

			expected := collectNext(NewParser(bytes.NewReader(buf)))
			actual := collect(NewParser(bytes.NewReader(buf)).All(), true)
			Expect(actual).To(Equal(expected), "fixture %s", name)
		}
	})

	DescribeTable("should not yield io.EOF", func(name string) {
		expected := readAll(NewParser(bytes.NewReader(readFixture(name))))
		Expect(expected).NotTo(BeEmpty())

		parser := NewParser(openFixture(name))
		Expect(collect(parser.All(), false)).To(HaveLen(len(expected)))

		// The checksum after the EOF token must not be read as data.
		Expect(collect(parser.All(), false)).To(BeEmpty())

		_, err := parser.Next()
		Expect(err).To(Equal(io.EOF))
		Expect(collect(parser.All(), false)).To(BeEmpty())
	},
		EntryDescription("%s"),
		Entry(nil, "keys_with_expiry"),
		Entry(nil, "rdb_version_5_with_checksum"),
		Entry(nil, "redis_812_collections"),
	)

	It("should continue from the next token after the loop is stopped", func() {
		buf := readFixture("redis_72_collections")
		expected := collect(NewParser(bytes.NewReader(buf)).All(), false)
		Expect(len(expected)).To(BeNumerically(">", 10))

		parser := NewParser(bytes.NewReader(buf))

		var actual []token

		for data, err := range parser.All() {
			actual = append(actual, token{data, err})

			if len(actual) == 5 {
				break
			}
		}

		// Mix Next and All to make sure they share the state.
		data, err := parser.Next()
		actual = append(actual, token{data, err})
		actual = append(actual, collect(parser.All(), false)...)
		Expect(actual).To(Equal(expected))
	})

	It("should continue after skipping a module", func() {
		Expect(collect(NewParser(makeDump(12, moduleData)).All(), false)).To(Equal([]token{
			{Err: UnsupportedDataTypeError{DataType: typeModule2}},
			sentinel,
		}))
	})

	It("should continue after skipping a GCRA", func() {
		gcra := append([]byte{36}, "\x01k\x81\x00\x06\x00\x00\x00\x00\x00\x00"...)
		Expect(collect(NewParser(makeDump(17, gcra)).All(), false)).To(Equal([]token{
			{Err: UnsupportedDataTypeError{DataType: typeGCRA}},
			sentinel,
		}))
	})

	It("should stop when the loop is stopped at a skipped error", func() {
		parser := NewParser(makeDump(12, moduleData))
		Expect(collect(parser.All(), true)).To(HaveLen(1))
		Expect(collect(parser.All(), false)).To(Equal([]token{sentinel}))
	})

	It("should stop after an error which can't be recovered", func() {
		Expect(collect(NewParser(makeDump(12, []byte{26})).All(), false)).To(Equal([]token{
			{Err: UnsupportedDataTypeError{DataType: 26}},
		}))

		parser := NewParser(makeDump(12, []byte{typeModule, 1, 'k'}))
		parser.KeyFilter = func(*DataKey) bool { return false }
		Expect(collect(parser.All(), false)).To(Equal([]token{
			{Err: UnsupportedDataTypeError{DataType: typeModule}},
		}))

		Expect(collect(NewParser(bytes.NewBufferString("YOMAN")).All(), false)).To(Equal([]token{
			{Err: ErrInvalidMagicString},
		}))
	})
})
