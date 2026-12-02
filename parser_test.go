package rdb

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/davecgh/go-spew/spew"
	. "github.com/onsi/ginkgo"
	. "github.com/onsi/gomega"
	. "github.com/onsi/gomega/gstruct"
	"github.com/onsi/gomega/types"
	"github.com/tommy351/goldga"
)

var _ = Describe("Parser", func() {
	matchGoldenFile := func() *goldga.Matcher {
		conf := spew.NewDefaultConfig()
		conf.DisablePointerAddresses = true
		conf.SortKeys = true
		conf.DisableCapacities = true

		matcher := goldga.Match()
		matcher.Serializer = &goldga.DumpSerializer{
			Config: conf,
		}

		return matcher
	}

	setupFixture := func(file **os.File, name string) {
		BeforeEach(func() {
			f, err := os.Open(fmt.Sprintf("fixtures/%s.rdb", name))
			Expect(err).NotTo(HaveOccurred())
			*file = f
		})

		AfterEach(func() {
			Expect((*file).Close()).To(Succeed())
		})
	}

	testDumpFile := func(name string) {
		Describe(name, func() {
			var file *os.File

			setupFixture(&file, name)

			It("should match the golden file", func() {
				Expect(readAll(NewParser(file))).To(matchGoldenFile())
			})
		})
	}

	// Basic
	testDumpFile("empty_database")
	testDumpFile("multiple_databases")
	testDumpFile("keys_with_expiry")
	testDumpFile("easily_compressible_string_key")
	testDumpFile("integer_keys")
	testDumpFile("non_ascii_values")
	testDumpFile("uncompressible_string_keys")
	testDumpFile("big_values")
	testDumpFile("multi_keys_with_expiry")

	// List
	testDumpFile("linkedlist")
	testDumpFile("ziplist_that_compresses_easily")
	testDumpFile("ziplist_that_doesnt_compress")
	testDumpFile("ziplist_with_integers")
	testDumpFile("quicklist")

	// Set
	testDumpFile("regular_set")
	testDumpFile("intset_16")
	testDumpFile("intset_32")
	testDumpFile("intset_64")

	// Sorted set
	testDumpFile("regular_sorted_set")
	testDumpFile("sorted_set_as_ziplist")

	// Hash
	testDumpFile("dictionary")
	testDumpFile("hash_as_ziplist")
	testDumpFile("zipmap_that_compresses_easily")
	testDumpFile("zipmap_that_doesnt_compress")
	testDumpFile("zipmap_with_big_values")

	// Redis 7+
	testDumpFile("redis_70_collections")
	testDumpFile("redis_70_function")
	testDumpFile("redis_72_collections")
	testDumpFile("redis_74_collections")
	testDumpFile("redis_74_hash_expiry")
	testDumpFile("redis_84_collections")
	testDumpFile("redis_84_hash_expiry")
	testDumpFile("redis_84_cluster")

	// Redis 8.6+
	testDumpFile("redis_812_hash_expiry")
	testDumpFile("redis_812_set_expiry")
	testDumpFile("redis_810_hash_template")
	testDumpFile("redis_812_hash_template")
	testDumpFile("redis_88_array")
	testDumpFile("redis_812_array")
	testDumpFile("redis_812_bitmap")
	testDumpFile("redis_812_no_evict")

	// Stream
	testDumpFile("redis_50_with_streams")
	testDumpFile("redis_70_stream")
	testDumpFile("redis_72_stream")
	testDumpFile("redis_86_stream")
	testDumpFile("redis_88_stream")
	testDumpFile("redis_812_stream")

	// RedisBloom
	testDumpFile("bloom_filter")
	testDumpFile("cuckoo_filter")

	for _, version := range []string{"86", "88", "810", "812"} {
		version := version

		It(fmt.Sprintf("should read the same collections from Redis %s", version), func() {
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
		})
	}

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

		testExcludeKey := func(filename, key string) {
			Describe(fmt.Sprintf("Exclude %s from %s", key, filename), func() {
				var file *os.File

				setupFixture(&file, filename)

				It("should exclude the key", func() {
					parser := NewParser(file)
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
				})
			})
		}

		// Basic
		testExcludeKey("parser_filters", "k1")
		testExcludeKey("parser_filters", "s1")
		testExcludeKey("parser_filters", "b1")

		// List
		testExcludeKey("parser_filters", "l10")
		testExcludeKey("linkedlist", "force_linkedlist")
		testExcludeKey("quicklist", "quicklist")
		testExcludeKey("ziplist_that_compresses_easily", "ziplist_compresses_easily")
		testExcludeKey("ziplist_that_doesnt_compress", "ziplist_doesnt_compress")
		testExcludeKey("ziplist_with_integers", "ziplist_with_integers")

		// Set
		testExcludeKey("parser_filters", "set1")
		testExcludeKey("regular_set", "regular_set")

		// Hash
		testExcludeKey("parser_filters", "h1")
		testExcludeKey("hash_as_ziplist", "zipmap_compresses_easily")

		// Sorted set
		testExcludeKey("parser_filters", "z1")
		testExcludeKey("regular_sorted_set", "force_sorted_set")
		testExcludeKey("sorted_set_as_ziplist", "sorted_set_as_ziplist")

		// RedisBloom
		testExcludeKey("bloom_parser_filters", "newFilter2")
		testExcludeKey("bloom_parser_filters", "newCuckooFilter2")

		Describe("Filter by database", func() {
			var file *os.File

			setupFixture(&file, "multiple_databases")

			It("should exclude database 0", func() {
				parser := NewParser(file)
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
			var file *os.File

			setupFixture(&file, "multi_keys_with_expiry")

			It("should reset state", func() {
				parser := NewParser(file)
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
