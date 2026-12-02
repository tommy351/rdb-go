package rdb

import (
	"errors"
	"strings"

	. "github.com/onsi/ginkgo"
	. "github.com/onsi/gomega"
)

var _ = Describe("Hash template", func() {
	// Template 1 has 2 fields: a and b
	const template = "\xf2\x01\x02\x01a\x01b"

	// These are copied from the output of DUMP in Redis 8.12. Redis does not write
	// them in dump files.
	for name, test := range map[string]struct {
		data     string
		expected map[string]string
	}{
		"listpack with listpack fields": {
			"\x1d\x01h\x00\x0d\x0d\x00\x00\x00\x02\x00\x81\x61\x02\x81\x62\x02\xff" +
				"\x0e\x0e\x00\x00\x00\x03\x00\x00\x01\x01\x01\x81\x78\x02\xff",
			map[string]string{"a": "1", "b": "x"},
		},
		"array with listpack fields": {
			"\x1f\x01h\x00\x0d\x0d\x00\x00\x00\x02\x00\x81\x61\x02\x81\x62\x02\xff" +
				"\xc0\x01\xc3\x09\x40\x46\x01\x78\x78\xe0\x39\x00\x01\x78\x78",
			map[string]string{"a": "1", "b": strings.Repeat("x", 70)},
		},
		"array with raw fields": {
			"\x1f\x01h\x01\x02\x01\x61\xc3\x09\x40\x46\x01\x66\x66\xe0\x39\x00\x01\x66\x66" +
				"\xc0\x01\xc0\x02",
			map[string]string{"a": "1", strings.Repeat("f", 70): "2"},
		},
	} {
		name, test := name, test

		It("should read and skip "+name, func() {
			expectHash(17, []byte(test.data), &HashData{
				DataKey: DataKey{Database: -1, Key: "h"},
				Value:   test.expected,
			})
		})
	}

	It("should return an error when the template is invalid", func() {
		for _, data := range []string{
			template + template,        // duplicated
			"\xf2\x01\x00",             // empty
			"\x20\x01h\x01",            // array, unknown template
			template + "\x20\x01h\x02", // array, unknown template
			template + "\x1e\x01h\x09" + "\x09\x00\x00\x00\x01\x00\x02\x01\xff", // listpack, unknown template
			template + "\x1e\x01h\x09" + "\x09\x00\x00\x00\x01\x00\x01\x01\xff", // listpack, missing values
		} {
			_, err := NewParser(makeDump(15, []byte(data))).Next()
			Expect(errors.As(err, &HashTemplateError{})).To(BeTrue())
		}
	})

	It("should return an error when a filtered hash uses an unknown template", func() {
		parser := NewParser(makeDump(15, []byte("\x20\x01h\x01")))
		parser.KeyFilter = func(*DataKey) bool { return false }
		_, err := parser.Next()
		Expect(err).To(Equal(HashTemplateError{ID: 1, Reason: "template does not exist"}))
	})

	It("should return an error when the format of fields is invalid", func() {
		_, err := NewParser(makeDump(15, []byte("\x1d\x01h\x02"))).Next()
		Expect(err).To(Equal(HashTemplateFormatError{Format: 2}))
	})
})
