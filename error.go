package rdb

import (
	"errors"
	"fmt"
)

// ErrInvalidMagicString is returned when a RDB dump file is not started with
// the magic string "REDIS".
var ErrInvalidMagicString = errors.New("invalid magic string")

type UnsupportedVersionError struct {
	Version int
}

func (u UnsupportedVersionError) Error() string {
	return fmt.Sprintf("unsupported version %d", u.Version)
}

type IntSetEncodingError struct {
	Encoding uint32
}

func (i IntSetEncodingError) Error() string {
	return fmt.Sprintf("invalid intset encoding %d", i.Encoding)
}

type LengthEncodingError struct {
	Encoding byte
}

func (l LengthEncodingError) Error() string {
	return fmt.Sprintf("invalid length encoding %d", l.Encoding)
}

type StringEncodingError struct {
	Encoding int
}

func (s StringEncodingError) Error() string {
	return fmt.Sprintf("invalid string encoding %d", s.Encoding)
}

type UnsupportedDataTypeError struct {
	DataType byte
}

func (u UnsupportedDataTypeError) Error() string {
	return fmt.Sprintf("unsupported data type %d", u.DataType)
}

type UnexpectedZipMapEndError struct {
	Key string
}

func (u UnexpectedZipMapEndError) Error() string {
	return fmt.Sprintf("unexpected end of zipmap for key %q", u.Key)
}

type ZipListHeaderError struct {
	Header byte
}

func (z ZipListHeaderError) Error() string {
	return fmt.Sprintf("invalid ziplist entry header %d", z.Header)
}

type ZipListLengthError struct {
	Length      int
	ValueLength int
}

func (z ZipListLengthError) Error() string {
	return fmt.Sprintf("invalid ziplist length %d, expected to be divisible by %d", z.Length, z.ValueLength)
}

type ZipListEndError struct {
	Value byte
}

func (z ZipListEndError) Error() string {
	return fmt.Sprintf("invalid ziplist end %d", z.Value)
}

type ModuleOpcodeError struct {
	Expected int
	Actual   int
}

func (r ModuleOpcodeError) Error() string {
	return fmt.Sprintf("illegal rdbModuleOpcode %d, expect:%d", r.Actual, r.Expected)
}

// ListPackError is returned when a listpack is corrupted.
type ListPackError struct {
	Offset int
	Reason string
}

func (l ListPackError) Error() string {
	return fmt.Sprintf("invalid listpack at offset %d: %s", l.Offset, l.Reason)
}

type ListPackLengthError struct {
	Length      int
	ValueLength int
}

func (l ListPackLengthError) Error() string {
	return fmt.Sprintf("invalid listpack length %d, expected to be divisible by %d", l.Length, l.ValueLength)
}

type QuickListContainerError struct {
	Container int
}

func (q QuickListContainerError) Error() string {
	return fmt.Sprintf("invalid quicklist container %d", q.Container)
}

// LengthOverflowError is returned when a length is too large to be an int.
type LengthOverflowError struct {
	Length uint64
}

func (l LengthOverflowError) Error() string {
	return fmt.Sprintf("length %d is too large", l.Length)
}

// HashTemplateError is returned when a hash template is invalid, or when it
// can't be used by a hash.
type HashTemplateError struct {
	ID     uint64
	Reason string
}

func (h HashTemplateError) Error() string {
	return fmt.Sprintf("invalid hash template %d: %s", h.ID, h.Reason)
}

type HashTemplateFormatError struct {
	Format int
}

func (h HashTemplateFormatError) Error() string {
	return fmt.Sprintf("invalid hash template format %d", h.Format)
}

type ArrayInsertIndexFlagError struct {
	Flag int
}

func (a ArrayInsertIndexFlagError) Error() string {
	return fmt.Sprintf("invalid array insert index flag %d", a.Flag)
}

type ArrayValueTypeError struct {
	Type int
}

func (a ArrayValueTypeError) Error() string {
	return fmt.Sprintf("invalid array value type %d", a.Type)
}

type StreamIDLengthError struct {
	Length int
}

func (s StreamIDLengthError) Error() string {
	return fmt.Sprintf("invalid stream ID length %d", s.Length)
}
