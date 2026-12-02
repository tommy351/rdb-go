package rdb

import (
	"errors"
	"math"

	. "github.com/onsi/ginkgo"
	. "github.com/onsi/gomega"
)

var _ = Describe("Array", func() {
	It("should read the insert index", func() {
		indexes := map[string]*uint64{}

		for _, data := range readAll(NewParser(makeDump(14,
			[]byte("\x1c\x01a\x01\x00\x00\x03\x01x"),
			[]byte("\x1c\x01b\x01\x01\x05\x05\x00\x01x"),
		))) {
			if array, ok := data.(*ArrayData); ok {
				Expect(array.Value).To(HaveLen(1))
				indexes[array.Key] = array.InsertIndex
			}
		}

		index := uint64(5)
		Expect(indexes).To(Equal(map[string]*uint64{"a": nil, "b": &index}))
	})

	It("should format floats as they are set", func() {
		for expected, value := range map[string]float64{
			"1.5":                     1.5,
			"-2.0":                    -2,
			"-0.0":                    math.Copysign(0, -1),
			"0.000001":                0.000001,
			"100000000000000000000.0": 1e20,
		} {
			Expect(formatArrayFloat(value)).To(Equal(expected))
		}
	})

	for name, filter := range map[string]func(*DataKey) bool{
		"read":    nil,
		"skipped": func(*DataKey) bool { return false },
	} {
		name, filter := name, filter

		It("should return an error when invalid data is "+name, func() {
			next := func(data string) error {
				parser := NewParser(makeDump(14, []byte(data)))
				parser.KeyFilter = filter

				for {
					if _, err := parser.Next(); err != nil {
						return err
					}
				}
			}

			Expect(next("\x1c\x01a\x01\x02")).To(Equal(ArrayInsertIndexFlagError{Flag: 2}))
			Expect(errors.As(next("\x1c\x01a\x01\x00\x00\x04"), &ArrayValueTypeError{})).To(BeTrue())
		})
	}
})
