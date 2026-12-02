package rdb

import "fmt"

// skipLengths skips n length-encoded integers. Values are read as uint64 because
// they may be arbitrary numbers, such as stream IDs, instead of lengths.
func skipLengths(r byteReader, n int) error {
	for i := 0; i < n; i++ {
		if _, err := readLength64(r); err != nil {
			return fmt.Errorf("failed to skip length: %w", err)
		}
	}

	return nil
}

func skipStrings(r byteReader, n int) error {
	for i := 0; i < n; i++ {
		if err := skipString(r); err != nil {
			return err
		}
	}

	return nil
}

func skipQuickList2(r byteReader) error {
	length, err := readLength(r)
	if err != nil {
		return fmt.Errorf("failed to read quicklist length: %w", err)
	}

	for i := 0; i < length; i++ {
		// container
		if err := skipLengths(r, 1); err != nil {
			return err
		}

		if err := skipString(r); err != nil {
			return err
		}
	}

	return nil
}

// skipMetadata skips entries in a collection. Every entry is an expiry followed
// by n strings, which are 2 in hashes (field and value) and 1 in sets.
func skipMetadata(r byteReader, n int) error {
	length, err := readLength(r)
	if err != nil {
		return fmt.Errorf("failed to read collection length: %w", err)
	}

	for i := 0; i < length; i++ {
		// expiry
		if err := skipLengths(r, 1); err != nil {
			return err
		}

		if err := skipStrings(r, n); err != nil {
			return err
		}
	}

	return nil
}

// skipModuleValue skips values written by a module until the EOF opcode. Every
// value is prefixed with its type so it works without knowing the module.
func skipModuleValue(r byteReader) error {
	for {
		opcode, err := readLength(r)
		if err != nil {
			return fmt.Errorf("failed to read module opcode: %w", err)
		}

		switch opcode {
		case rdbModuleOpcodeEOF:
			return nil
		case rdbModuleOpcodeSInt, rdbModuleOpcodeUInt:
			err = skipLengths(r, 1)
		case rdbModuleOpcodeFloat:
			err = skipBytes(r, 4)
		case rdbModuleOpcodeDouble:
			err = skipBinaryDouble(r)
		case rdbModuleOpcodeString:
			err = skipString(r)
		default:
			return ModuleOpcodeError{Expected: rdbModuleOpcodeEOF, Actual: opcode}
		}

		if err != nil {
			return err
		}
	}
}

// skipKeyMetadata skips metadata attached to a key by modules.
func skipKeyMetadata(r byteReader) error {
	length, err := readLength(r)
	if err != nil {
		return fmt.Errorf("failed to read key metadata length: %w", err)
	}

	for i := 0; i < length; i++ {
		// class
		if err := skipBytes(r, 4); err != nil {
			return err
		}

		if err := skipModuleValue(r); err != nil {
			return err
		}
	}

	return nil
}

func skipStream(r byteReader, dataType byte) error {
	listPacks, err := readLength(r)
	if err != nil {
		return fmt.Errorf("failed to read stream listpacks length: %w", err)
	}

	// Each listpack is prefixed with its master ID
	for i := 0; i < listPacks; i++ {
		if err := skipStrings(r, 2); err != nil {
			return err
		}
	}

	// length, last ID (ms, seq)
	metadata := 3

	if dataType >= typeStreamListPacks2 {
		// first ID (ms, seq), max deleted ID (ms, seq), entries added
		metadata += 5
	}

	if err := skipLengths(r, metadata); err != nil {
		return err
	}

	groups, err := readLength(r)
	if err != nil {
		return fmt.Errorf("failed to read stream groups length: %w", err)
	}

	for i := 0; i < groups; i++ {
		if err := skipStreamGroup(r, dataType); err != nil {
			return err
		}
	}

	if dataType >= typeStreamListPacks4 {
		return skipStreamProducers(r)
	}

	return nil
}

// skipStreamProducers skips idempotent producers, which are used by Redis to
// detect duplicated messages.
func skipStreamProducers(r byteReader) error {
	// duration, max entries
	if err := skipLengths(r, 2); err != nil {
		return err
	}

	producers, err := readLength(r)
	if err != nil {
		return fmt.Errorf("failed to read stream producers length: %w", err)
	}

	for i := 0; i < producers; i++ {
		// producer ID
		if err := skipString(r); err != nil {
			return err
		}

		entries, err := readLength(r)
		if err != nil {
			return fmt.Errorf("failed to read stream producer entries length: %w", err)
		}

		for j := 0; j < entries; j++ {
			// idempotent ID
			if err := skipString(r); err != nil {
				return err
			}

			// stream ID (ms, seq)
			if err := skipLengths(r, 2); err != nil {
				return err
			}
		}
	}

	// entries added, duplicated entries
	return skipLengths(r, 2)
}

func skipStreamGroup(r byteReader, dataType byte) error {
	// name
	if err := skipString(r); err != nil {
		return err
	}

	// last ID (ms, seq)
	metadata := 2

	if dataType >= typeStreamListPacks2 {
		// entries read
		metadata++
	}

	if err := skipLengths(r, metadata); err != nil {
		return err
	}

	pending, err := readLength(r)
	if err != nil {
		return fmt.Errorf("failed to read stream pending entries length: %w", err)
	}

	for i := 0; i < pending; i++ {
		// ID, delivery time
		if err := skipBytes(r, streamIDSize+8); err != nil {
			return err
		}

		// delivery count
		if err := skipLengths(r, 1); err != nil {
			return err
		}
	}

	consumers, err := readLength(r)
	if err != nil {
		return fmt.Errorf("failed to read stream consumers length: %w", err)
	}

	for i := 0; i < consumers; i++ {
		if err := skipStreamConsumer(r, dataType); err != nil {
			return err
		}
	}

	if dataType >= typeStreamListPacks5 {
		// entries released by XNACK
		return skipRawStreamIDs(r)
	}

	return nil
}

func skipRawStreamIDs(r byteReader) error {
	length, err := readLength(r)
	if err != nil {
		return fmt.Errorf("failed to read stream IDs length: %w", err)
	}

	for i := 0; i < length; i++ {
		if err := skipBytes(r, streamIDSize); err != nil {
			return err
		}
	}

	return nil
}

func skipStreamConsumer(r byteReader, dataType byte) error {
	// name
	if err := skipString(r); err != nil {
		return err
	}

	// seen time
	times := 8

	if dataType >= typeStreamListPacks3 {
		// active time
		times += 8
	}

	if err := skipBytes(r, times); err != nil {
		return err
	}

	// pending entries
	return skipRawStreamIDs(r)
}
