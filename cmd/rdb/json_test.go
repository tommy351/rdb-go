package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/afero"
	"github.com/tommy351/goldga"
)

var _ = Describe("JSONPrinter", func() {
	DescribeTable("should match the golden file", func(name string) {
		file, err := os.Open(fmt.Sprintf("../../fixtures/%s.rdb", name))
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(file.Close)

		var buf bytes.Buffer
		Expect(printParserData(file, NewJSONPrinter(&buf))).To(Succeed())

		var data []interface{}
		Expect(json.NewDecoder(&buf).Decode(&data)).To(Succeed())
		Expect(data).To(goldga.Match(
			goldga.WithSerializer(&goldga.JSONSerializer{}),
			goldga.WithStorage(&goldga.SingleStorage{
				Path: filepath.Join("testdata", "json", name+".golden"),
				Fs:   afero.NewOsFs(),
			}),
		))
	},
		EntryDescription("%s"),
		// Basic
		Entry(nil, "empty_database"),
		Entry(nil, "keys_with_expiry"),
		Entry(nil, "multiple_databases"),
		// List
		Entry(nil, "ziplist_that_doesnt_compress"),
		Entry(nil, "ziplist_with_integers"),
		// Set
		Entry(nil, "regular_set"),
		Entry(nil, "intset_16"),
		// Sorted Set
		Entry(nil, "sorted_set_as_ziplist"),
		// Hash
		Entry(nil, "hash_as_ziplist"),
		Entry(nil, "redis_812_hash_template"),
		// Stream
		Entry(nil, "redis_70_stream"),
		Entry(nil, "redis_812_stream"),
		// Array
		Entry(nil, "redis_812_array"),
		// Bitmap
		Entry(nil, "redis_812_bitmap"),
	)
})
