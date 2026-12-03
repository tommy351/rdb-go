package rdb

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"iter"
	"strconv"
	"time"
)

const (
	len6Bit   = 0
	len14Bit  = 1
	len32Bit  = 0x80
	len64Bit  = 0x81
	lenEncVal = 3

	opCodeNoEvict      = 241
	opCodeHashTemplate = 242
	opCodeKeyMetadata  = 243
	opCodeSlotInfo     = 244
	opCodeFunction2    = 245
	opCodeModuleAux    = 247
	opCodeIdle         = 248
	opCodeFreq         = 249
	opCodeAux          = 250
	opCodeResizeDB     = 251
	opCodeExpireTimeMS = 252
	opCodeExpireTime   = 253
	opCodeSelectDB     = 254
	opCodeEOF          = 255

	typeString              = 0
	typeList                = 1
	typeSet                 = 2
	typeZSet                = 3
	typeHash                = 4
	typeZSet2               = 5
	typeModule              = 6
	typeModule2             = 7
	typeHashZipMap          = 9
	typeListZipList         = 10
	typeSetIntSet           = 11
	typeZSetZipList         = 12
	typeHashZipList         = 13
	typeListQuickList       = 14
	typeStreamListPacks     = 15
	typeHashListPack        = 16
	typeZSetListPack        = 17
	typeListQuickList2      = 18
	typeStreamListPacks2    = 19
	typeSetListPack         = 20
	typeStreamListPacks3    = 21
	typeHashMetadataPreGA   = 22 // Redis 7.4 RC
	typeHashListPackExPreGA = 23 // Redis 7.4 RC
	typeHashMetadata        = 24
	typeHashListPackEx      = 25
	typeStreamListPacks4    = 26
	typeStreamListPacks5    = 27
	typeArray               = 28

	// Field names of these hashes are stored in a template. Types without the
	// "Ref" suffix contain the template.
	typeHashTemplateListPack    = 29
	typeHashTemplateListPackRef = 30
	typeHashTemplateArray       = 31
	typeHashTemplateArrayRef    = 32

	typeBitmap        = 33
	typeSetListPackEx = 34
	typeSetMetadata   = 35

	// The type ID of GCRA depends on the version. Old IDs are used by other types
	// in newer versions, so they are always converted to typeGCRA.
	typeGCRA      = 36
	typeGCRARDB14 = 29
	typeGCRARDB15 = 33

	encInt8  = 0
	encInt16 = 1
	encInt32 = 2
	encLZF   = 3

	minVersion = 1
	maxVersion = 17

	rdbModuleOpcodeEOF    = 0
	rdbModuleOpcodeSInt   = 1
	rdbModuleOpcodeUInt   = 2
	rdbModuleOpcodeFloat  = 3
	rdbModuleOpcodeDouble = 4
	rdbModuleOpcodeString = 5

	// module ID is encoded using given module name
	// https://github.com/redis/redis/blob/24187ed8e396625cc44a6bbeeb87e01aec55c27d/src/module.c#L6599-L6615
	redisBloomBloomFilter  = 3465209449566631940 // MBbloom--
	redisBloomCuckooFilter = 3465209449562641412 // MBbloomCF
)

var (
	magicString     = []byte("REDIS")
	errContinueLoop = errors.New("continue loop")

	// errEOFOpcode is returned by nextLoop when the EOF opcode is read. It is
	// different from io.EOF, so the end of the reader can't be mistaken for the
	// end of the dump file.
	errEOFOpcode = errors.New("EOF opcode")

	// errZipMapEnd is returned by zipMapIterator.readLength when the end of a
	// zipmap is read.
	errZipMapEnd = errors.New("end of zipmap")
)

// Parser parses a RDB dump file.
type Parser struct {
	KeyFilter func(key *DataKey) bool

	reader      byteReader
	initialized bool
	done        bool
	version     int
	templates   hashTemplates
	db          int
	expiry      *time.Time
	dataType    *byte
	key         string
	iterator    iterator
}

// NewParser returns a new Parser to read from r.
func NewParser(r io.Reader) *Parser {
	return &Parser{
		reader: newBufferReader(r),
		db:     -1,

		templates: hashTemplates{},
	}
}

// All returns an iterator over the tokens of the dump file. Each token is one
// of the following types:
//
//	*Aux
//	*DatabaseSize
//	*StringData
//	*ListHead, *ListEntry, *ListData
//	*SetHead, *SetEntry, *SetData
//	*SortedSetHead, *SortedSetEntry, *SortedSetData
//	*HashHead, *HashEntry, *HashData
//	*StreamHead, *StreamEntry, *StreamData
//	*ArrayHead, *ArrayEntry, *ArrayData
//	*BitmapData
//	*BloomFilter, *CuckooFilter
//
// The iteration ends when the EOF token is read. When an error occurs, it is
// yielded with a nil token and the iteration ends. The exception is a module
// (except modules from Redis 4.0 RC) or a GCRA, which can't be decoded but is
// skipped: an UnsupportedDataTypeError is yielded and the iteration continues
// with the next key unless the loop is stopped.
//
// When the file ends before the EOF token, including an empty file, an error
// matching io.ErrUnexpectedEOF is yielded, because the file is truncated.
//
// The parser reads the dump file in a single pass, so tokens are consumed as they
// are yielded. If the loop is stopped early, the next call to All or Next
// continues from the next token.
//
//	for data, err := range parser.All() {
//		if err != nil {
//			return err
//		}
//
//		// ...
//	}
func (p *Parser) All() iter.Seq2[interface{}, error] {
	return func(yield func(interface{}, error) bool) {
		for {
			data, result, err := p.next()
			if result == readEOF || !yield(data, err) || result == readFailed {
				return
			}
		}
	}
}

// Next reads data from the reader until the next token and returns it. See All
// for the types of tokens.
//
// Next returns an UnsupportedDataTypeError when the data can't be decoded. If
// the data is skipped as described in All, Next can be called again to read the
// next key.
//
// Next returns a io.EOF error when a EOF token is read. When the file ends
// before the EOF token, Next returns an error matching io.ErrUnexpectedEOF
// instead.
func (p *Parser) Next() (interface{}, error) {
	data, result, err := p.next()
	if result == readEOF {
		return nil, io.EOF
	}

	return data, err
}

// readResult is the kind of result returned by Parser.next.
type readResult int

const (
	// readToken means a token is read.
	readToken readResult = iota

	// readSkipped means the data can't be decoded but is skipped, so the next
	// key can still be read. The error is an UnsupportedDataTypeError.
	readSkipped

	// readEOF means the EOF token is read.
	readEOF

	// readFailed means an error occurred and the parser can't continue.
	readFailed
)

// skippedDataError is returned by readData when the data is skipped because it
// can't be decoded, so the next key can still be read.
type skippedDataError struct {
	UnsupportedDataTypeError
}

// next reads the next token and returns the kind of the result.
func (p *Parser) next() (interface{}, readResult, error) {
	// Don't read the checksum or anything after the EOF token.
	if p.done {
		return nil, readEOF, nil
	}

	if !p.initialized {
		if err := p.verifyMagicString(); err != nil {
			return nil, readFailed, err
		}

		if err := p.verifyVersion(); err != nil {
			return nil, readFailed, err
		}

		p.initialized = true
	}

	p.expiry = nil

	for {
		data, err := p.nextLoop()

		switch {
		case err == nil:
			return data, readToken, nil
		case errors.Is(err, errContinueLoop):
			continue
		case errors.Is(err, errEOFOpcode):
			p.done = true

			return nil, readEOF, nil
		}

		// readData does not wrap skippedDataError. A type assertion is used
		// because errors.As allocates.
		if s, ok := err.(skippedDataError); ok {
			return nil, readSkipped, s.UnsupportedDataTypeError
		}

		return nil, readFailed, err
	}
}

func (p *Parser) verifyMagicString() error {
	buf, err := p.reader.ReadBytes(len(magicString))
	if err != nil {
		return fmt.Errorf("failed to read magic string: %w", err)
	}

	if !bytes.Equal(buf, magicString) {
		return ErrInvalidMagicString
	}

	return nil
}

func (p *Parser) verifyVersion() error {
	s, err := readStringByLength(p.reader, 4)
	if err != nil {
		return fmt.Errorf("failed to read version: %w", err)
	}

	version, err := strconv.Atoi(s)
	if err != nil {
		return fmt.Errorf("invalid version %q: %w", s, err)
	}

	if version < minVersion || version > maxVersion {
		return UnsupportedVersionError{Version: version}
	}

	p.version = version

	return nil
}

// resolveDataType returns the data type of a type ID in the dump file. It returns
// false if the ID is not a data type in the version of the dump file. The ID may
// be an unsupported opcode in this case.
func (p *Parser) resolveDataType(id byte) (byte, bool) {
	// The last ID and the ID of GCRA, which is 0 if it is not supported
	var last, gcra byte

	switch {
	case p.version >= 17:
		last, gcra = typeGCRA, typeGCRA
	case p.version >= 15:
		last, gcra = typeGCRARDB15, typeGCRARDB15
	case p.version >= 14:
		last, gcra = typeGCRARDB14, typeGCRARDB14
	case p.version >= 13:
		last = typeStreamListPacks4
	default:
		last = typeHashListPackEx
	}

	if gcra != 0 && id == gcra {
		return typeGCRA, true
	}

	return id, id <= last
}

func (p *Parser) nextLoop() (interface{}, error) {
	if p.dataType != nil {
		data, err := p.readData()
		if err != nil {
			return nil, err
		}

		return data, nil
	}

	typeID, err := readByte(p.reader)
	if err != nil {
		return nil, fmt.Errorf("failed to read data type: %w", err)
	}

	switch typeID {
	case opCodeExpireTimeMS:
		if p.expiry, err = readMillisecondsTime(p.reader); err != nil {
			return nil, fmt.Errorf("failed to read expire time ms: %w", err)
		}

		return nil, errContinueLoop

	case opCodeExpireTime:
		if p.expiry, err = readSecondsTime(p.reader); err != nil {
			return nil, fmt.Errorf("failed to read expire time: %w", err)
		}

		return nil, errContinueLoop

	case opCodeIdle:
		if _, err := readLength(p.reader); err != nil {
			return nil, fmt.Errorf("failed to read idle: %w", err)
		}

		return nil, errContinueLoop

	case opCodeFreq:
		if _, err := readByte(p.reader); err != nil {
			return nil, fmt.Errorf("failed to read freq: %w", err)
		}

		return nil, errContinueLoop

	case opCodeSelectDB:
		if p.db, err = readLength(p.reader); err != nil {
			return nil, fmt.Errorf("failed to read database selector: %w", err)
		}

		return nil, errContinueLoop

	case opCodeAux:
		key, err := readString(p.reader)
		if err != nil {
			return nil, fmt.Errorf("failed to read aux key: %w", err)
		}

		value, err := readString(p.reader)
		if err != nil {
			return nil, fmt.Errorf("failed to read aux value: %w", err)
		}

		return &Aux{Key: key, Value: value}, nil

	case opCodeResizeDB:
		dbSize, err := readLength(p.reader)
		if err != nil {
			return nil, fmt.Errorf("failed to read database size: %w", err)
		}

		expireSize, err := readLength(p.reader)
		if err != nil {
			return nil, fmt.Errorf("failed to read expire size: %w", err)
		}

		return &DatabaseSize{
			Size:   dbSize,
			Expire: expireSize,
		}, nil

	case opCodeNoEvict:
		// This opcode does not have any data
		return nil, errContinueLoop

	case opCodeHashTemplate:
		if err := p.templates.read(p.reader); err != nil {
			return nil, err
		}

		return nil, errContinueLoop

	case opCodeKeyMetadata:
		if err := skipKeyMetadata(p.reader); err != nil {
			return nil, fmt.Errorf("failed to skip key metadata: %w", err)
		}

		return nil, errContinueLoop

	case opCodeSlotInfo:
		// slot ID, slot size, expires slot size
		if err := skipLengths(p.reader, 3); err != nil {
			return nil, fmt.Errorf("failed to skip slot info: %w", err)
		}

		return nil, errContinueLoop

	case opCodeFunction2:
		if err := skipString(p.reader); err != nil {
			return nil, fmt.Errorf("failed to skip function: %w", err)
		}

		return nil, errContinueLoop

	case opCodeModuleAux:
		// module ID
		if err := skipLengths(p.reader, 1); err != nil {
			return nil, fmt.Errorf("failed to skip module aux ID: %w", err)
		}

		if err := skipModuleValue(p.reader); err != nil {
			return nil, fmt.Errorf("failed to skip module aux: %w", err)
		}

		return nil, errContinueLoop

	case opCodeEOF:
		// TODO: verify checksum
		return nil, errEOFOpcode
	}

	// Opcodes are not followed by a key, so this must be checked before reading
	// the key.
	dataType, ok := p.resolveDataType(typeID)
	if !ok {
		return nil, UnsupportedDataTypeError{DataType: typeID}
	}

	if p.key, err = readString(p.reader); err != nil {
		return nil, fmt.Errorf("failed to read key: %w", err)
	}

	p.dataType = &dataType

	return nil, errContinueLoop
}

func (p *Parser) readData() (interface{}, error) {
	// KeyFilter must not be called again after a collection is partially read,
	// because skipData only works at the beginning of the data.
	if p.iterator != nil {
		value, err := p.iterator.Next()

		// Iterators return io.EOF unwrapped. It is compared directly, so io.EOF
		// wrapped in a read error can't end the collection.
		if err == io.EOF {

			p.dataType = nil
			p.expiry = nil
			p.iterator = nil

			return nil, errContinueLoop
		}

		if err != nil {
			return nil, fmt.Errorf("iterator error: %w", err)
		}

		return value, nil
	}

	key := DataKey{
		Key:      p.key,
		Expiry:   p.expiry,
		Database: p.db,
	}

	if p.KeyFilter != nil && !p.KeyFilter(&key) {
		if err := p.skipData(); err != nil {
			return nil, err
		}

		p.dataType = nil
		p.expiry = nil

		return nil, errContinueLoop
	}

	switch *p.dataType {
	case typeString:
		value, err := readString(p.reader)
		if err != nil {
			return nil, fmt.Errorf("failed to read string: %w", err)
		}

		p.dataType = nil

		return &StringData{DataKey: key, Value: value}, nil

	case typeList:
		p.iterator = &seqIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: stringValueReader{},
			Mapper:      listMapper{},
		}

		return nil, errContinueLoop

	case typeSet:
		p.iterator = &seqIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: stringValueReader{},
			Mapper:      setMapper{},
		}

		return nil, errContinueLoop

	case typeZSet, typeZSet2:
		p.iterator = &seqIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: sortedSetValueReader{Type: *p.dataType},
			Mapper:      sortedSetMapper{},
		}

		return nil, errContinueLoop

	case typeHash:
		p.iterator = &seqIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: hashValueReader{},
			Mapper:      hashMapper{},
		}

		return nil, errContinueLoop

	case typeHashZipMap:
		p.iterator = &zipMapIterator{
			DataKey: key,
			Reader:  p.reader,
			Mapper:  hashMapper{},
		}

		return nil, errContinueLoop

	case typeListZipList:
		p.iterator = &zipListIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: listZipListValueReader{},
			Mapper:      listMapper{},
			ValueLength: 1,
		}

		return nil, errContinueLoop

	case typeSetIntSet:
		p.iterator = &intSetIterator{
			DataKey: key,
			Reader:  p.reader,
			Mapper:  setMapper{},
		}

		return nil, errContinueLoop

	case typeZSetZipList:
		p.iterator = &zipListIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: sortedSetZipListValueReader{},
			Mapper:      sortedSetMapper{},
			ValueLength: 2,
		}

		return nil, errContinueLoop

	case typeHashZipList:
		p.iterator = &zipListIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: hashZipListValueReader{},
			Mapper:      hashMapper{},
			ValueLength: 2,
		}

		return nil, errContinueLoop

	case typeListQuickList:
		p.iterator = &quickListIterator{
			DataKey: key,
			Reader:  p.reader,
			Mapper:  listMapper{},
		}

		return nil, errContinueLoop

	case typeListQuickList2:
		p.iterator = &quickListIterator{
			DataKey:  key,
			Reader:   p.reader,
			Mapper:   listMapper{},
			ListPack: true,
		}

		return nil, errContinueLoop

	case typeSetListPack:
		p.iterator = &listPackIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: stringListPackValueReader{},
			Mapper:      setMapper{},
			ValueLength: 1,
		}

		return nil, errContinueLoop

	case typeZSetListPack:
		p.iterator = &listPackIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: sortedSetListPackValueReader{},
			Mapper:      sortedSetMapper{},
			ValueLength: 2,
		}

		return nil, errContinueLoop

	case typeHashListPack:
		p.iterator = &listPackIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: hashListPackValueReader{},
			Mapper:      hashMapper{},
			ValueLength: 2,
		}

		return nil, errContinueLoop

	case typeHashListPackEx, typeHashListPackExPreGA:
		if *p.dataType == typeHashListPackEx {
			// The minimum expiry is not needed because expiries in the listpack
			// are absolute.
			if err := skipBytes(p.reader, 8); err != nil {
				return nil, fmt.Errorf("failed to skip hash min expiry: %w", err)
			}
		}

		p.iterator = &listPackIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: hashListPackValueReader{WithExpiry: true},
			Mapper:      hashMapper{},
			ValueLength: 3,
		}

		return nil, errContinueLoop

	case typeHashMetadata, typeHashMetadataPreGA:
		var expiryBase int64

		if *p.dataType == typeHashMetadata {
			var err error

			if expiryBase, err = readExpiryBase(p.reader); err != nil {
				return nil, err
			}
		}

		p.iterator = &seqIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: hashMetadataValueReader{ExpiryBase: expiryBase},
			Mapper:      hashMapper{},
		}

		return nil, errContinueLoop

	case typeHashTemplateListPack, typeHashTemplateListPackRef,
		typeHashTemplateArray, typeHashTemplateArrayRef:
		valueReader, err := newHashTemplateValueReader(p.reader, *p.dataType, p.templates)
		if err != nil {
			return nil, err
		}

		length := len(valueReader.Fields)
		p.iterator = &seqIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: valueReader,
			Mapper:      hashMapper{},
			FixedLength: &length,
		}

		return nil, errContinueLoop

	case typeSetListPackEx:
		// The minimum expiry is not needed because expiries in the listpack are
		// absolute.
		if err := skipBytes(p.reader, 8); err != nil {
			return nil, fmt.Errorf("failed to skip set min expiry: %w", err)
		}

		p.iterator = &listPackIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: setExpiryListPackValueReader{},
			Mapper:      setMapper{},
			ValueLength: 2,
		}

		return nil, errContinueLoop

	case typeSetMetadata:
		expiryBase, err := readExpiryBase(p.reader)
		if err != nil {
			return nil, err
		}

		p.iterator = &seqIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: setMetadataValueReader{ExpiryBase: expiryBase},
			Mapper:      setMapper{},
		}

		return nil, errContinueLoop

	case typeStreamListPacks, typeStreamListPacks2, typeStreamListPacks3,
		typeStreamListPacks4, typeStreamListPacks5:
		p.iterator = &streamIterator{
			DataKey:  key,
			Reader:   p.reader,
			DataType: *p.dataType,
		}

		return nil, errContinueLoop

	case typeArray:
		length, insertIndex, err := readArrayHeader(p.reader)
		if err != nil {
			return nil, err
		}

		p.iterator = &seqIterator{
			DataKey:     key,
			Reader:      p.reader,
			ValueReader: arrayValueReader{},
			Mapper:      arrayMapper{InsertIndex: insertIndex},
			FixedLength: &length,
		}

		return nil, errContinueLoop

	case typeBitmap:
		data, err := readBitmap(p.reader, key)
		if err != nil {
			return nil, err
		}

		p.dataType = nil

		return data, nil

	case typeModule2:
		moduleID, err := readLength64(p.reader)
		if err != nil {
			return nil, fmt.Errorf("failed to read module ID: %w", err)
		}

		if err := skipModuleValue(p.reader); err != nil {
			return nil, err
		}

		p.dataType = nil

		switch moduleID {
		case redisBloomBloomFilter:
			return &BloomFilter{key}, nil
		case redisBloomCuckooFilter:
			return &CuckooFilter{key}, nil
		}

		// TODO: support TopK, TDigest, CountMinSketch and other modules
		return nil, skippedDataError{UnsupportedDataTypeError{DataType: typeModule2}}
	}

	dataType := *p.dataType

	// Skip the value so the next key can still be read after the error.
	if err := p.skipData(); err != nil {
		return nil, err
	}

	p.dataType = nil

	return nil, skippedDataError{UnsupportedDataTypeError{DataType: dataType}}
}

func (p *Parser) skipData() error {
	switch *p.dataType {
	case typeString, typeHashZipMap, typeListZipList, typeSetIntSet, typeZSetZipList, typeHashZipList,
		typeHashListPack, typeZSetListPack, typeSetListPack, typeHashListPackExPreGA:
		return skipString(p.reader)

	case typeList, typeSet:
		length, err := readLength(p.reader)
		if err != nil {
			return fmt.Errorf("failed to read list length: %w", err)
		}

		return skipStrings(p.reader, length)

	case typeZSet, typeZSet2:
		length, err := readLength(p.reader)
		if err != nil {
			return fmt.Errorf("failed to read zset length: %w", err)
		}

		for i := 0; i < length; i++ {
			if err := skipString(p.reader); err != nil {
				return err
			}

			if *p.dataType == typeZSet2 {
				err = skipBinaryDouble(p.reader)
			} else {
				err = skipFloat(p.reader)
			}

			if err != nil {
				return err
			}
		}

	case typeHash:
		length, err := readLength(p.reader)
		if err != nil {
			return fmt.Errorf("failed to read hash length: %w", err)
		}

		return skipStrings(p.reader, length*2)

	case typeListQuickList:
		length, err := readLength(p.reader)
		if err != nil {
			return fmt.Errorf("failed to read quicklist length: %w", err)
		}

		return skipStrings(p.reader, length)

	case typeListQuickList2:
		return skipQuickList2(p.reader)

	case typeHashListPackEx, typeSetListPackEx:
		// min expiry
		if err := skipBytes(p.reader, 8); err != nil {
			return err
		}

		return skipString(p.reader)

	case typeHashMetadata:
		// min expiry
		if err := skipBytes(p.reader, 8); err != nil {
			return err
		}

		return skipMetadata(p.reader, 2)

	case typeHashMetadataPreGA:
		return skipMetadata(p.reader, 2)

	case typeSetMetadata:
		// min expiry
		if err := skipBytes(p.reader, 8); err != nil {
			return err
		}

		return skipMetadata(p.reader, 1)

	case typeHashTemplateListPack, typeHashTemplateListPackRef,
		typeHashTemplateArray, typeHashTemplateArrayRef:
		return skipTemplateHash(p.reader, *p.dataType, p.templates)

	case typeArray:
		return skipArray(p.reader)

	case typeBitmap:
		return skipBitmap(p.reader)

	case typeGCRA:
		// theoretical arrival time
		return skipLengths(p.reader, 1)

	case typeModule2:
		// module ID
		if err := skipLengths(p.reader, 1); err != nil {
			return err
		}

		return skipModuleValue(p.reader)

	case typeStreamListPacks, typeStreamListPacks2, typeStreamListPacks3,
		typeStreamListPacks4, typeStreamListPacks5:
		return skipStream(p.reader, *p.dataType)

	default:
		// The size of the data is unknown, including typeModule which is only used
		// in Redis 4.0 RC.
		return UnsupportedDataTypeError{DataType: *p.dataType}
	}

	return nil
}
