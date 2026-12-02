package rdb

import "fmt"

// BitmapData contains a roaring bitmap, which is a data type added in Redis 8.12.
// Bitmaps stored as strings are returned as StringData.
//
// The bitmap is not expanded because its length is not limited by the size of
// the dump file. A few bytes may represent a bitmap of many terabytes.
type BitmapData struct {
	DataKey

	// Length is the number of bytes of the bitmap when it is expanded, including
	// trailing zeros which are not stored in Roaring.
	Length uint64

	// Roaring contains offsets of bits which are set. Offsets are the same as the
	// ones used in GETBIT and SETBIT, so offset 0 is the most significant bit of
	// the first byte. It is encoded in the 64-bit portable format, which can be
	// read by most roaring bitmap libraries. The content is not validated.
	//
	// https://github.com/RoaringBitmap/RoaringFormatSpec
	Roaring []byte
}

func readBitmap(r byteReader, key DataKey) (*BitmapData, error) {
	length, err := readLength64(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read bitmap length: %w", err)
	}

	buf, err := readStringEncoding(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read roaring bitmap: %w", err)
	}

	return &BitmapData{
		DataKey: key,
		Length:  length,
		// buf must be copied because it may be reused by the reader
		Roaring: append([]byte{}, buf...),
	}, nil
}

func skipBitmap(r byteReader) error {
	// length
	if err := skipLengths(r, 1); err != nil {
		return err
	}

	return skipString(r)
}
