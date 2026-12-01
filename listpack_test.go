package rdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"

	. "github.com/onsi/ginkgo"
	. "github.com/onsi/gomega"
)

// makeListPack joins encoded entries, which must include their backlen.
func makeListPack(length uint16, entries ...[]byte) []byte {
	body := bytes.Join(entries, nil)
	buf := make([]byte, listPackHeaderSize, listPackHeaderSize+len(body)+1)
	binary.LittleEndian.PutUint32(buf, uint32(cap(buf)))
	binary.LittleEndian.PutUint16(buf[4:], length)

	return append(append(buf, body...), listPackEnd)
}

func readListPack(data []byte) ([]string, error) {
	r, err := newListPackReader(data)
	if err != nil {
		return nil, err
	}

	var result []string

	for i := 0; i < r.length; i++ {
		s, err := r.ReadString()
		if err != nil {
			return nil, err
		}

		result = append(result, s)
	}

	return result, nil
}

var _ = Describe("listPackReader", func() {
	It("should read an empty listpack", func() {
		Expect(readListPack(makeListPack(0))).To(BeEmpty())
	})

	It("should read strings at backlen boundaries", func() {
		// The entry size is the string length + 5 bytes of the encoding header
		for size, backLen := range map[int]int{
			127: 1, 128: 2, 16382: 2, 16383: 3, 16384: 3, 2097150: 3, 2097151: 4,
		} {
			s := strings.Repeat("x", size-5)
			header := []byte{0xf0, 0, 0, 0, 0}
			binary.LittleEndian.PutUint32(header[1:], uint32(len(s)))

			data := makeListPack(2, header, []byte(s), make([]byte, backLen), []byte{1, 1})
			result, err := readListPack(data)
			Expect(err).NotTo(HaveOccurred())
			Expect(result).To(HaveLen(2))
			Expect(result[0] == s).To(BeTrue())
			Expect(result[1]).To(Equal("1"))
		}
	})

	It("should count entries when the length is unknown", func() {
		n := listPackUnknownLength + 10
		data := makeListPack(listPackUnknownLength, bytes.Repeat([]byte{1, 1}, n))
		r, err := newListPackReader(data)
		Expect(err).NotTo(HaveOccurred())
		Expect(r.length).To(Equal(n))
	})

	It("should return an error instead of io.EOF when data is truncated", func() {
		valid := makeListPack(4, []byte("\x81a\x02"), []byte("\xe0\x01b\x03"),
			[]byte("\xf0\x01\x00\x00\x00c\x06"), []byte("\xf4\x01\x02\x03\x04\x05\x06\x07\x08\x09"))
		_, err := readListPack(valid)
		Expect(err).NotTo(HaveOccurred())

		for i := 0; i < len(valid); i++ {
			data := append([]byte{}, valid[:i]...)

			if i >= 4 {
				binary.LittleEndian.PutUint32(data, uint32(i))
			}

			_, err := readListPack(data)
			Expect(errors.As(err, &ListPackError{})).To(BeTrue())
			Expect(errors.Is(err, io.EOF)).To(BeFalse())
		}
	})

	It("should return an error when data is invalid", func() {
		for _, data := range [][]byte{
			makeListPack(2, []byte{1, 1}),                            // wrong length
			makeListPack(1, []byte{0xf5, 1}),                         // invalid encoding
			makeListPack(1, []byte{1, 1, listPackEnd}),               // early end
			makeListPack(1, []byte{0xf0, 0xff, 0xff, 0xff, 0xff, 1}), // string too long
		} {
			_, err := readListPack(data)
			Expect(errors.As(err, &ListPackError{})).To(BeTrue())
		}
	})

	It("should return an error when entries are not in pairs", func() {
		lp := makeListPack(1, []byte{1, 1})
		data := append([]byte{typeHashListPack, 1, 'h', byte(len(lp))}, lp...)
		_, err := NewParser(makeDump(12, data)).Next()
		Expect(errors.As(err, &ListPackLengthError{})).To(BeTrue())
	})
})

var _ = Describe("quicklist", func() {
	It("should return an error when the container is invalid", func() {
		parser := NewParser(makeDump(12, []byte{typeListQuickList2, 1, 'l', 1, 3}))
		_, err := parser.Next()
		Expect(err).NotTo(HaveOccurred())
		_, err = parser.Next()
		Expect(errors.As(err, &QuickListContainerError{})).To(BeTrue())
	})

	It("should return indexes in the whole list", func() {
		var indexes []int

		for _, data := range readAll(NewParser(bytes.NewReader(readFixture("redis_72_collections")))) {
			if entry, ok := data.(*ListEntry); ok && entry.Key == "list_plain" {
				indexes = append(indexes, entry.Index)
			}
		}

		Expect(indexes).To(Equal([]int{0, 1, 2}))
	})
})
