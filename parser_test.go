package rdb

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"

	"github.com/davecgh/go-spew/spew"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	. "github.com/onsi/gomega/gstruct"
	"github.com/onsi/gomega/types"
	"github.com/spf13/afero"
	"github.com/tommy351/goldga"
)

var _ = Describe("Parser", func() {
	conf := spew.NewDefaultConfig()
	conf.DisablePointerAddresses = true
	conf.SortKeys = true
	conf.DisableCapacities = true
	serializer := &goldga.DumpSerializer{Config: conf}

	matchGoldenFile := func(name string) *goldga.Matcher {
		return goldga.Match(
			goldga.WithSerializer(serializer),
			goldga.WithStorage(&goldga.SingleStorage{
				Path: filepath.Join("testdata", "parser", name+".golden"),
				Fs:   afero.NewOsFs(),
			}),
		)
	}

	DescribeTable("should match the golden file", func(name string) {
		Expect(readAll(NewParser(openFixture(name)))).To(matchGoldenFile(name))
	},
		EntryDescription("%s"),
		// Basic
		Entry(nil, "empty_database"),
		Entry(nil, "multiple_databases"),
		Entry(nil, "keys_with_expiry"),
		Entry(nil, "easily_compressible_string_key"),
		Entry(nil, "integer_keys"),
		Entry(nil, "non_ascii_values"),
		Entry(nil, "uncompressible_string_keys"),
		Entry(nil, "big_values"),
		Entry(nil, "multi_keys_with_expiry"),

		// List
		Entry(nil, "linkedlist"),
		Entry(nil, "ziplist_that_compresses_easily"),
		Entry(nil, "ziplist_that_doesnt_compress"),
		Entry(nil, "ziplist_with_integers"),
		Entry(nil, "quicklist"),

		// Set
		Entry(nil, "regular_set"),
		Entry(nil, "intset_16"),
		Entry(nil, "intset_32"),
		Entry(nil, "intset_64"),

		// Sorted set
		Entry(nil, "regular_sorted_set"),
		Entry(nil, "sorted_set_as_ziplist"),

		// Hash
		Entry(nil, "dictionary"),
		Entry(nil, "hash_as_ziplist"),
		Entry(nil, "zipmap_that_compresses_easily"),
		Entry(nil, "zipmap_that_doesnt_compress"),
		Entry(nil, "zipmap_with_big_values"),

		// Redis 7+
		Entry(nil, "redis_70_collections"),
		Entry(nil, "redis_70_function"),
		Entry(nil, "redis_72_collections"),
		Entry(nil, "redis_74_collections"),
		Entry(nil, "redis_74_hash_expiry"),
		Entry(nil, "redis_84_collections"),
		Entry(nil, "redis_84_hash_expiry"),
		Entry(nil, "redis_84_cluster"),

		// Redis 8.6+
		Entry(nil, "redis_812_hash_expiry"),
		Entry(nil, "redis_812_set_expiry"),
		Entry(nil, "redis_810_hash_template"),
		Entry(nil, "redis_812_hash_template"),
		Entry(nil, "redis_88_array"),
		Entry(nil, "redis_812_array"),
		Entry(nil, "redis_812_bitmap"),
		Entry(nil, "redis_812_no_evict"),

		// Stream
		Entry(nil, "redis_50_with_streams"),
		Entry(nil, "redis_70_stream"),
		Entry(nil, "redis_72_stream"),
		Entry(nil, "redis_86_stream"),
		Entry(nil, "redis_88_stream"),
		Entry(nil, "redis_812_stream"),

		// RedisBloom
		Entry(nil, "bloom_filter"),
		Entry(nil, "cuckoo_filter"),
	)

	DescribeTable("should read the same collections as Redis 8.4", func(version string) {
		// The order of keys is random
		readCollections := func(name string) map[string]interface{} {
			result := map[string]interface{}{}

			for _, data := range readAll(NewParser(bytes.NewReader(readFixture(name)))) {
				// The last data of each key contains all entries
				if key, ok := dataKeyOf(data); ok {
					result[key.Key] = data
				}
			}

			return result
		}

		expected := readCollections("redis_84_collections")
		Expect(expected).To(HaveLen(8))
		Expect(readCollections("redis_" + version + "_collections")).To(Equal(expected))
	},
		EntryDescription("Redis %s"),
		Entry(nil, "86"),
		Entry(nil, "88"),
		Entry(nil, "810"),
		Entry(nil, "812"),
	)

	When("file is not started with the magic string", func() {
		It("should return ErrInvalidMagicString", func() {
			parser := NewParser(bytes.NewBufferString("YOMAN"))
			_, err := parser.Next()
			Expect(err).To(Equal(ErrInvalidMagicString))
		})
	})

	When("version is not a number", func() {
		It("should return error", func() {
			parser := NewParser(bytes.NewBufferString("REDISxxxx"))
			_, err := parser.Next()
			Expect(err).To(MatchError(HavePrefix(`invalid version "xxxx"`)))
		})
	})

	When("version < 1", func() {
		It("should return UnsupportedVersionError", func() {
			parser := NewParser(bytes.NewBufferString("REDIS0000"))
			_, err := parser.Next()
			Expect(err).To(Equal(UnsupportedVersionError{Version: 0}))
		})
	})

	When("version > 17", func() {
		It("should return UnsupportedVersionError", func() {
			parser := NewParser(bytes.NewBufferString("REDIS0018"))
			_, err := parser.Next()
			Expect(err).To(Equal(UnsupportedVersionError{Version: 18}))
		})
	})

	Describe("KeyFilter", func() {
		expectKeyTo := func(actual interface{}, matcher types.GomegaMatcher) {
			Expect(actual).To(PointTo(MatchFields(IgnoreExtras, Fields{
				"DataKey": MatchFields(IgnoreExtras, Fields{
					"Key": matcher,
				}),
			})))
		}

		DescribeTable("should exclude the key", func(filename, key string) {
			parser := NewParser(openFixture(filename))
			parser.KeyFilter = func(k *DataKey) bool {
				return k.Key != key
			}

			for {
				data, err := parser.Next()

				if errors.Is(err, io.EOF) {
					break
				}

				Expect(err).NotTo(HaveOccurred())

				switch data.(type) {
				case *Aux, *DatabaseSize:
				default:
					expectKeyTo(data, Not(Equal(key)))
				}
			}
		},
			EntryDescription("exclude %[2]s from %[1]s"),
			// Basic
			Entry(nil, "parser_filters", "k1"),
			Entry(nil, "parser_filters", "s1"),
			Entry(nil, "parser_filters", "b1"),

			// List
			Entry(nil, "parser_filters", "l10"),
			Entry(nil, "linkedlist", "force_linkedlist"),
			Entry(nil, "quicklist", "quicklist"),
			Entry(nil, "ziplist_that_compresses_easily", "ziplist_compresses_easily"),
			Entry(nil, "ziplist_that_doesnt_compress", "ziplist_doesnt_compress"),
			Entry(nil, "ziplist_with_integers", "ziplist_with_integers"),

			// Set
			Entry(nil, "parser_filters", "set1"),
			Entry(nil, "regular_set", "regular_set"),

			// Hash
			Entry(nil, "parser_filters", "h1"),
			Entry(nil, "hash_as_ziplist", "zipmap_compresses_easily"),

			// Sorted set
			Entry(nil, "parser_filters", "z1"),
			Entry(nil, "regular_sorted_set", "force_sorted_set"),
			Entry(nil, "sorted_set_as_ziplist", "sorted_set_as_ziplist"),

			// RedisBloom
			Entry(nil, "bloom_parser_filters", "newFilter2"),
			Entry(nil, "bloom_parser_filters", "newCuckooFilter2"),
		)

		Describe("Filter by database", func() {
			It("should exclude database 0", func() {
				parser := NewParser(openFixture("multiple_databases"))
				parser.KeyFilter = func(k *DataKey) bool {
					return k.Database > 0
				}

				for {
					data, err := parser.Next()

					if errors.Is(err, io.EOF) {
						break
					}

					Expect(err).NotTo(HaveOccurred())
					expectKeyTo(data, Equal("key_in_second_database"))
				}
			})
		})

		Describe("when key is filtered", func() {
			It("should reset state", func() {
				parser := NewParser(openFixture("multi_keys_with_expiry"))
				parser.KeyFilter = func(key *DataKey) bool {
					// "a2" is the first key inserted into the database.
					// Here we skipped the first key to see if the expiry will be
					// set to the next key "a1", which does not have an expiry.
					return key.Key != "a2"
				}

				result := map[string]bool{}

				for {
					data, err := parser.Next()

					if errors.Is(err, io.EOF) {
						break
					}

					Expect(err).NotTo(HaveOccurred())

					if d, ok := data.(*StringData); ok {
						result[d.Key] = d.Expiry != nil
					}
				}

				Expect(result).To(Equal(map[string]bool{
					"a1": false,
					"a0": true,
				}))
			})
		})
	})
})
