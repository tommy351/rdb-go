package rdb

import "fmt"

const (
	hashTemplateFieldsListPack = 0
	hashTemplateFieldsRaw      = 1
)

// hashTemplates contains field names shared by hashes. Keys are template IDs.
type hashTemplates map[uint64][]string

func (h hashTemplates) get(id uint64) ([]string, error) {
	fields, ok := h[id]
	if !ok {
		return nil, HashTemplateError{ID: id, Reason: "template does not exist"}
	}

	return fields, nil
}

// read reads a template record, which is written before all keys.
func (h hashTemplates) read(r byteReader) error {
	id, err := readLength64(r)
	if err != nil {
		return fmt.Errorf("failed to read hash template ID: %w", err)
	}

	if _, ok := h[id]; ok {
		return HashTemplateError{ID: id, Reason: "template is duplicated"}
	}

	fields, err := readHashTemplateFields(r)
	if err != nil {
		return err
	}

	if len(fields) == 0 {
		return HashTemplateError{ID: id, Reason: "template is empty"}
	}

	h[id] = fields

	return nil
}

func readHashTemplateFields(r byteReader) ([]string, error) {
	length, err := readLength(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read hash template length: %w", err)
	}

	var fields []string

	for i := 0; i < length; i++ {
		field, err := readString(r)
		if err != nil {
			return nil, fmt.Errorf("failed to read hash template field: %w", err)
		}

		fields = append(fields, field)
	}

	return fields, nil
}

// readInlineHashTemplate reads field names stored in the hash itself. Redis only
// writes them in the output of DUMP, but also accepts them in dump files.
func readInlineHashTemplate(r byteReader) ([]string, error) {
	format, err := readLength(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read hash template format: %w", err)
	}

	switch format {
	case hashTemplateFieldsRaw:
		return readHashTemplateFields(r)

	case hashTemplateFieldsListPack:
		buf, err := readListPackData(r)
		if err != nil {
			return nil, fmt.Errorf("failed to read hash template fields: %w", err)
		}

		fields, err := buf.ReadStrings(buf.length)
		if err != nil {
			return nil, fmt.Errorf("failed to read hash template field: %w", err)
		}

		return fields, nil
	}

	return nil, HashTemplateFormatError{Format: format}
}

// hashTemplateValueReader reads the values of a hash in the order of fields in
// its template.
type hashTemplateValueReader struct {
	Fields []string

	// ListPack contains the values. They are read from the dump file directly
	// when it is nil.
	ListPack *listPackReader

	index int
}

func (h *hashTemplateValueReader) ReadValue(r byteReader) (interface{}, error) {
	var (
		value string
		err   error
	)

	if h.ListPack != nil {
		value, err = h.ListPack.ReadString()
	} else {
		value, err = readString(r)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to read template hash value: %w", err)
	}

	result := HashValue{
		Index: h.Fields[h.index],
		Value: value,
	}

	h.index++

	return result, nil
}

func newHashTemplateValueReader(
	r byteReader, dataType byte, templates hashTemplates,
) (*hashTemplateValueReader, error) {
	fields, err := readHashTemplateHeader(r, dataType, templates)
	if err != nil {
		return nil, err
	}

	if dataType != typeHashTemplateListPack && dataType != typeHashTemplateListPackRef {
		return &hashTemplateValueReader{Fields: fields}, nil
	}

	buf, err := readListPackData(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read template hash values: %w", err)
	}

	// The first entry is the template ID. It is meaningless if the fields are
	// stored in the hash.
	id, err := buf.ReadInt()
	if err != nil {
		return nil, fmt.Errorf("failed to read hash template ID: %w", err)
	}

	if dataType == typeHashTemplateListPackRef {
		if fields, err = templates.get(uint64(id)); err != nil {
			return nil, err
		}
	}

	if buf.length != len(fields)+1 {
		return nil, HashTemplateError{ID: uint64(id), Reason: "number of values mismatch"}
	}

	return &hashTemplateValueReader{Fields: fields, ListPack: buf}, nil
}

// readHashTemplateHeader reads the data before values and returns field names.
// It returns nil for typeHashTemplateListPackRef, because the template ID is
// stored together with the values.
func readHashTemplateHeader(r byteReader, dataType byte, templates hashTemplates) ([]string, error) {
	switch dataType {
	case typeHashTemplateListPack, typeHashTemplateArray:
		return readInlineHashTemplate(r)

	case typeHashTemplateArrayRef:
		id, err := readLength64(r)
		if err != nil {
			return nil, fmt.Errorf("failed to read hash template ID: %w", err)
		}

		return templates.get(id)
	}

	return nil, nil
}

func skipTemplateHash(r byteReader, dataType byte, templates hashTemplates) error {
	fields, err := readHashTemplateHeader(r, dataType, templates)
	if err != nil {
		return err
	}

	switch dataType {
	case typeHashTemplateListPack, typeHashTemplateListPackRef:
		return skipString(r)
	}

	return skipStrings(r, len(fields))
}
