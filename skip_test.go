package rdb

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/ioutil"
	"reflect"
	"time"

	. "github.com/onsi/ginkgo"
	. "github.com/onsi/gomega"
)

func readFixture(name string) []byte {
	buf, err := ioutil.ReadFile(fmt.Sprintf("fixtures/%s.rdb", name))
	Expect(err).NotTo(HaveOccurred())

	return buf
}

func readAll(parser *Parser) []interface{} {
	var result []interface{}

	for {
		data, err := parser.Next()
		if errors.Is(err, io.EOF) {
			return result
		}

		Expect(err).NotTo(HaveOccurred())
		result = append(result, data)
	}
}

func dataKeyOf(data interface{}) (DataKey, bool) {
	field := reflect.ValueOf(data).Elem().FieldByName("DataKey")
	if !field.IsValid() {
		return DataKey{}, false
	}

	return field.Interface().(DataKey), true
}

// makeDump returns a dump containing the given data followed by a string key.
func makeDump(version int, data ...[]byte) *bytes.Buffer {
	buf := bytes.NewBufferString(fmt.Sprintf("REDIS%04d", version))

	for _, b := range data {
		buf.Write(b)
	}

	buf.WriteString("\x00\x08sentinel\x02ok\xff")

	return buf
}

var _ = Describe("Skip data", func() {
	for _, test := range []struct {
		name  string
		types []byte
	}{
		{"redis_70_collections", []byte{
			typeHashListPack, typeZSetListPack, typeListQuickList2, typeSetIntSet, typeString,
		}},
		{"redis_72_collections", []byte{
			typeHashListPack, typeZSetListPack, typeListQuickList2, typeSetListPack,
		}},
		{"redis_74_collections", []byte{typeSetListPack}},
		{"redis_74_hash_expiry", []byte{typeHashMetadata, typeHashListPackEx}},
		{"redis_84_collections", []byte{typeSetListPack}},
		{"redis_84_hash_expiry", []byte{typeHashMetadata, typeHashListPackEx}},
		{"redis_84_cluster", []byte{typeString}},
	} {
		test := test

		It(fmt.Sprintf("should only exclude the filtered key from %s", test.name), func() {
			buf := readFixture(test.name)
			all := readAll(NewParser(bytes.NewReader(buf)))
			types := map[byte]bool{}
			keys := map[string]bool{}

			parser := NewParser(bytes.NewReader(buf))
			parser.KeyFilter = func(key *DataKey) bool {
				types[*parser.dataType] = true
				keys[key.Key] = true

				return false
			}
			readAll(parser)

			for _, t := range test.types {
				Expect(types).To(HaveKey(t))
			}

			for key := range keys {
				var expected []interface{}

				for _, data := range all {
					if k, ok := dataKeyOf(data); !ok || k.Key != key {
						expected = append(expected, data)
					}
				}

				key := key
				parser := NewParser(bytes.NewReader(buf))
				parser.KeyFilter = func(k *DataKey) bool { return k.Key != key }
				Expect(readAll(parser)).To(Equal(expected))
			}
		})
	}

	for _, test := range []struct {
		name     string
		dataType byte
	}{
		{"redis_50_with_streams", typeStreamListPacks},
		{"redis_70_stream", typeStreamListPacks2},
		{"redis_72_stream", typeStreamListPacks3},
	} {
		test := test

		Describe(test.name, func() {
			It("should read other keys when streams are filtered", func() {
				var streams, others int

				parser := NewParser(bytes.NewReader(readFixture(test.name)))
				parser.KeyFilter = func(key *DataKey) bool {
					if *parser.dataType == test.dataType {
						streams++

						return false
					}

					others++

					return true
				}

				Expect(readAll(parser)).NotTo(BeEmpty())
				Expect(streams).To(BeNumerically(">", 0))
				Expect(others).To(BeNumerically(">", 0))
			})

			It("should be able to continue after UnsupportedDataTypeError", func() {
				var unsupported int

				parser := NewParser(bytes.NewReader(readFixture(test.name)))

				for {
					_, err := parser.Next()
					if errors.Is(err, io.EOF) {
						break
					}

					if err != nil {
						Expect(err).To(Equal(UnsupportedDataTypeError{DataType: test.dataType}))
						unsupported++
					}
				}

				Expect(unsupported).To(BeNumerically(">", 0))
				Expect(parser.key).NotTo(BeEmpty())
			})
		})
	}

	It("should skip filtered modules", func() {
		keys := 0
		parser := NewParser(bytes.NewReader(readFixture("redis_40_with_module")))
		parser.KeyFilter = func(*DataKey) bool {
			keys++

			return false
		}
		readAll(parser)
		Expect(keys).To(BeNumerically(">", 1))
	})

	It("should skip module aux", func() {
		// This fixture does not have any keys
		result := readAll(NewParser(bytes.NewReader(readFixture("redis_60_with_module_aux"))))
		Expect(result).To(HaveLen(5))
		Expect(result[4]).To(Equal(&Aux{Key: "aof-preamble", Value: "0"}))

		aux := []byte("\xf7\x81\xb5\xeb-\xff\xfa\xddl\x01\x02\x02\x05\x03foo\x00")
		Expect(readAll(NewParser(makeDump(12, aux)))).To(Equal([]interface{}{
			&StringData{DataKey: DataKey{Database: -1, Key: "sentinel"}, Value: "ok"},
		}))
	})

	It("should skip all value types in modules and continue after the error", func() {
		module := []byte("\x07\x01m" +
			"\x81\xff\xff\xff\xff\xff\xff\xff\xff" + // module ID
			"\x01\x81\xff\xff\xff\xff\xff\xff\xff\xff" + // signed integer
			"\x02\x01" + // unsigned integer
			"\x03\x00\x00\x00\x00" + // float
			"\x04\x00\x00\x00\x00\x00\x00\x00\x00" + // double
			"\x05\x03foo" + // string
			"\x00")
		parser := NewParser(makeDump(12, module))
		_, err := parser.Next()
		Expect(err).To(Equal(UnsupportedDataTypeError{DataType: typeModule2}))
		Expect(readAll(parser)).To(Equal([]interface{}{
			&StringData{DataKey: DataKey{Database: -1, Key: "sentinel"}, Value: "ok"},
		}))
	})

	It("should skip data larger than the buffer", func() {
		data := make([]byte, maxBufferSize*2+1)
		reader := newBufferReader(bytes.NewReader(append(data, 42)))
		Expect(skipBytes(reader, len(data))).To(Succeed())
		Expect(readByte(reader)).To(Equal(byte(42)))
	})

	It("should not return io.EOF when skipped data is truncated between chunks", func() {
		reader := newBufferReader(bytes.NewReader(make([]byte, maxBufferSize)))
		err := skipBytes(reader, maxBufferSize+1)
		Expect(errors.Is(err, io.ErrUnexpectedEOF)).To(BeTrue())
		Expect(errors.Is(err, io.EOF)).To(BeFalse())
	})

	It("should return an error on unknown module opcodes", func() {
		parser := NewParser(makeDump(12, []byte("\xf7\x01\x06")))
		_, err := parser.Next()
		Expect(errors.As(err, &ModuleOpcodeError{})).To(BeTrue())
	})

	It("should return an error when the size of filtered data is unknown", func() {
		for _, t := range []byte{typeModule, 8} {
			parser := NewParser(makeDump(12, []byte{t, 1, 'k'}))
			parser.KeyFilter = func(*DataKey) bool { return false }
			_, err := parser.Next()
			Expect(err).To(Equal(UnsupportedDataTypeError{DataType: t}))
		}
	})

	It("should return an error on unknown opcodes and data types", func() {
		for _, t := range []byte{26, 33, 241, 242, 243, 246} {
			_, err := NewParser(makeDump(12, []byte{t})).Next()
			Expect(err).To(Equal(UnsupportedDataTypeError{DataType: t}))
		}
	})

	It("should return an error when the length overflows", func() {
		_, err := NewParser(makeDump(12, []byte("\x00\x81\xff\xff\xff\xff\xff\xff\xff\xff"))).Next()
		Expect(errors.As(err, &LengthOverflowError{})).To(BeTrue())
	})

	It("should call KeyFilter only once for each collection", func() {
		calls := map[string]int{}
		parser := NewParser(makeDump(12,
			[]byte("\xfc\x00\x98\x7f\x33\xbb\x03\x00\x00"), // expiry
			[]byte("\x02\x01s\x02\x01a\x01b"),
		))
		parser.KeyFilter = func(key *DataKey) bool {
			calls[key.Key]++

			return key.Key == "sentinel" || key.Expiry != nil
		}

		result := readAll(parser)
		Expect(calls).To(Equal(map[string]int{"s": 1, "sentinel": 1}))
		Expect(result).To(HaveLen(5))
		Expect(result[3].(*SetData).Value).To(Equal([]string{"a", "b"}))
	})
})

var _ = Describe("Hash field expiry", func() {
	expiry := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	expected := map[string]time.Time{
		"a": expiry,
		"b": expiry.Add(1234 * time.Millisecond),
	}

	for _, name := range []string{"redis_74_hash_expiry", "redis_84_hash_expiry"} {
		name := name

		It(fmt.Sprintf("should be read from %s", name), func() {
			var keys []string

			for _, data := range readAll(NewParser(bytes.NewReader(readFixture(name)))) {
				if hash, ok := data.(*HashData); ok {
					keys = append(keys, hash.Key)
					Expect(hash.FieldExpiry).To(Equal(expected))
				}
			}

			Expect(keys).To(ConsistOf("listpack", "hashtable"))
		})
	}

	for name, data := range map[string][]byte{
		// 1000 in listpack is encoded as a 13-bit integer: 0xc3 0xe8
		"listpack": append([]byte("\x17\x01h\x16"), makeListPack(6,
			[]byte("\x81a\x02"), []byte("\x01\x01"), []byte("\xc3\xe8\x02"),
			[]byte("\x81b\x02"), []byte("\x02\x01"), []byte("\x00\x01"))...),
		"hash table": []byte("\x16\x01h\x02\x43\xe8\x01a\x011\x00\x01b\x012"),
	} {
		data := data

		It(fmt.Sprintf("should be absolute in pre-GA %s", name), func() {
			result := readAll(NewParser(makeDump(12, data)))
			Expect(result).To(HaveLen(5))
			Expect(result[3]).To(Equal(&HashData{
				DataKey:     DataKey{Database: -1, Key: "h"},
				Value:       map[string]string{"a": "1", "b": "2"},
				FieldExpiry: map[string]time.Time{"a": time.Unix(1, 0).UTC()},
			}))

			parser := NewParser(makeDump(12, data))
			parser.KeyFilter = func(key *DataKey) bool { return key.Key != "h" }
			Expect(readAll(parser)).To(HaveLen(1))
		})
	}

	It("should not overflow after year 2262", func() {
		// The maximum expiry of hash fields
		Expect(millisecondsTime(1 << 46).Year()).To(Equal(4199))
	})
})
