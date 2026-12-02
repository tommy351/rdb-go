package rdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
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

func readListPackStrings(data []byte) ([]string, error) {
	r, err := newListPackReader(data)
	if err != nil {
		return nil, err
	}

	return r.ReadStrings(r.length)
}

var _ = Describe("listPackReader", func() {
	It("should read an empty listpack", func() {
		Expect(readListPackStrings(makeListPack(0))).To(BeEmpty())
	})

	It("should read strings at backlen boundaries", func() {
		for _, test := range []struct {
			size    int
			backLen string
		}{
			{127, "\xff"},
			{128, "\x01\x80"},
			{16382, "\x7f\xfe"},
			{16383, "\x00\xff\xff"},
			{16384, "\x01\x80\x80"},
			{2097150, "\x7f\xff\xfe"},
			{2097151, "\x00\xff\xff\xff"},
			// Compact backlen
			{16383, "\x7f\xff"},
			{2097151, "\x7f\xff\xff"},
		} {
			// The entry size is the string length + 5 bytes of the encoding header
			s := strings.Repeat("x", test.size-5)
			header := []byte{0xf0, 0, 0, 0, 0}
			binary.LittleEndian.PutUint32(header[1:], uint32(len(s)))

			data := makeListPack(2, header, []byte(s), []byte(test.backLen), []byte{1, 1})
			result, err := readListPackStrings(data)
			Expect(err).NotTo(HaveOccurred())
			Expect(result).To(HaveLen(2))
			Expect(result[0] == s).To(BeTrue())
			Expect(result[1]).To(Equal("1"))
		}
	})

	for name, backLen := range map[string]string{
		"redis_88_backlen":  "x\x7f\xff\x81",
		"redis_810_backlen": "x\x7f\xff\x81",
		"redis_812_backlen": "x\x00\xff\xff\x81",
	} {
		name, backLen := name, backLen

		It(fmt.Sprintf("should read entries at the backlen boundary from %s", name), func() {
			raw := ""
			lengths := map[string]int{}
			parser := NewParser(bytes.NewReader(readFixture(name)))

			for {
				data, err := parser.Next()
				if errors.Is(err, io.EOF) {
					break
				}

				Expect(err).NotTo(HaveOccurred())

				switch v := data.(type) {
				case *HashHead:
					if v.Key == "hash16383" {
						raw = string(parser.iterator.(*listPackIterator).buf.data)
					}
				case *HashData:
					Expect(v.Value).To(HaveKeyWithValue("b", "1"))
					lengths[v.Key] = len(v.Value["a"])
				case *StreamData:
					Expect(v.Value).To(HaveLen(1))
					Expect(v.Value[0].Fields).To(HaveLen(2))
					Expect(v.Value[0].Fields[1]).To(Equal(StreamField{Name: "b", Value: "1"}))
					lengths[v.Key] = len(v.Value[0].Fields[0].Value)
				}
			}

			Expect(strings.Contains(raw, backLen)).To(BeTrue())
			Expect(lengths).To(Equal(map[string]int{
				"hash16382": 16377, "hash16383": 16378, "hash16384": 16379, "stream": 16378,
			}))
		})
	}

	It("should read integers stored as strings", func() {
		r, err := newListPackReader(makeListPack(2, []byte("\x82-5\x03"), []byte("\xdf\xfb\x02")))
		Expect(err).NotTo(HaveOccurred())
		Expect(r.ReadInt()).To(Equal(int64(-5)))
		Expect(r.ReadInt()).To(Equal(int64(-5)))
		Expect(r.Done()).To(BeTrue())
	})

	It("should return an error when an integer is expected", func() {
		r, err := newListPackReader(makeListPack(1, []byte("\x81a\x02")))
		Expect(err).NotTo(HaveOccurred())
		_, err = r.ReadInt()
		Expect(errors.As(err, &ListPackError{})).To(BeTrue())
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
		_, err := readListPackStrings(valid)
		Expect(err).NotTo(HaveOccurred())

		for i := 0; i < len(valid); i++ {
			data := append([]byte{}, valid[:i]...)

			if i >= 4 {
				binary.LittleEndian.PutUint32(data, uint32(i))
			}

			_, err := readListPackStrings(data)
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
			_, err := readListPackStrings(data)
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
