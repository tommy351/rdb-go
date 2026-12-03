package rdb

import (
	"bytes"
	"crypto/rand"
	"errors"
	"io"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func makeRandBuffer(n int) []byte {
	buf := make([]byte, n)
	_, err := rand.Read(buf)
	Expect(err).NotTo(HaveOccurred())

	return buf
}

func mustReadBytes(data []byte, err error) []byte {
	Expect(err).NotTo(HaveOccurred())

	return data
}

var _ = Describe("sliceReader", func() {
	It("read data", func() {
		buf := makeRandBuffer(10)
		reader := newSliceReader(buf)

		Expect(mustReadBytes(reader.ReadBytes(4))).To(Equal(buf[0:4]))
		Expect(mustReadBytes(reader.ReadBytes(6))).To(Equal(buf[4:10]))
	})

	It("unexpected EOF", func() {
		buf := makeRandBuffer(10)
		reader := newSliceReader(buf)

		Expect(mustReadBytes(reader.ReadBytes(4))).To(Equal(buf[0:4]))

		// A short read is not allowed
		actual, err := reader.ReadBytes(8)
		Expect(actual).To(BeNil())
		Expect(err).To(Equal(io.ErrUnexpectedEOF))

		Expect(mustReadBytes(reader.ReadBytes(6))).To(Equal(buf[4:10]))

		_, err = reader.ReadBytes(1)
		Expect(err).To(Equal(io.ErrUnexpectedEOF))
	})
})

var _ = Describe("bufferReader", func() {
	It("small data", func() {
		buf := makeRandBuffer(4)
		reader := newBufferReader(bytes.NewReader(buf))

		Expect(mustReadBytes(reader.ReadBytes(1))).To(Equal(buf[0:1]))
		Expect(mustReadBytes(reader.ReadBytes(2))).To(Equal(buf[1:3]))
	})

	It("unexpected EOF", func() {
		buf := makeRandBuffer(4)
		reader := newBufferReader(bytes.NewReader(buf))

		actual, err := reader.ReadBytes(5)
		Expect(actual).To(BeNil())
		Expect(errors.Is(err, io.ErrUnexpectedEOF)).To(BeTrue())
	})

	DescribeTable("should not return io.EOF at the end of the data", func(size, n int) {
		buf := makeRandBuffer(size)
		reader := newBufferReader(bytes.NewReader(buf))

		Expect(mustReadBytes(reader.ReadBytes(size))).To(Equal(buf))

		_, err := reader.ReadBytes(n)
		Expect(errors.Is(err, io.EOF)).To(BeFalse())
		Expect(errors.Is(err, io.ErrUnexpectedEOF)).To(BeTrue())
	},
		Entry("empty", 0, 1),
		Entry("small read", 4, 1),
		Entry("larger than max buffer size", 4, maxBufferSize+1),
	)

	It("larger than max buffer size", func() {
		buf := makeRandBuffer(4100)
		reader := newBufferReader(bytes.NewReader(buf))

		Expect(mustReadBytes(reader.ReadBytes(1))).To(Equal(buf[0:1]))
		Expect(mustReadBytes(reader.ReadBytes(4097))).To(Equal(buf[1:4098]))
		Expect(mustReadBytes(reader.ReadBytes(2))).To(Equal(buf[4098:4100]))
	})

	It("gradually extend the capacity", func() {
		buf := makeRandBuffer(8000)
		reader := newBufferReader(bytes.NewReader(buf))

		Expect(mustReadBytes(reader.ReadBytes(4))).To(Equal(buf[0:4]))
		Expect(mustReadBytes(reader.ReadBytes(513))).To(Equal(buf[4:517]))
		Expect(mustReadBytes(reader.ReadBytes(1025))).To(Equal(buf[517:1542]))
		Expect(mustReadBytes(reader.ReadBytes(2049))).To(Equal(buf[1542:3591]))
		Expect(mustReadBytes(reader.ReadBytes(4097))).To(Equal(buf[3591:7688]))
		Expect(mustReadBytes(reader.ReadBytes(200))).To(Equal(buf[7688:7888]))
		Expect(mustReadBytes(reader.ReadBytes(100))).To(Equal(buf[7888:7988]))
	})

	It("move remaining data to the front", func() {
		buf := makeRandBuffer(1200)
		reader := newBufferReader(bytes.NewReader(buf))

		Expect(mustReadBytes(reader.ReadBytes(200))).To(Equal(buf[0:200]))
		Expect(mustReadBytes(reader.ReadBytes(400))).To(Equal(buf[200:600]))
		Expect(mustReadBytes(reader.ReadBytes(600))).To(Equal(buf[600:1200]))
	})
})
