//nolint:gosec
package main

import (
	"bytes"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-redis/redis/v7"
	"github.com/phayes/freeport"
)

// Redis versions are pinned because they decide the RDB version and encodings.
const (
	redis62  = "redis:6.2.14-alpine" // RDB 9
	redis70  = "redis:7.0.15-alpine" // RDB 10
	redis72  = "redis:7.2.4-alpine"  // RDB 11
	redis74  = "redis:7.4.0-alpine"  // RDB 12
	redis84  = "redis:8.4.0-alpine"  // RDB 12
	redis86  = "redis:8.6.0-alpine"  // RDB 13
	redis88  = "redis:8.8.0-alpine"  // RDB 14
	redis810 = "redis:8.10.0-alpine" // RDB 15
	redis812 = "redis:8.12.0-alpine" // RDB 17
)

// 2100-01-01T00:00:00Z. A fixed time in the far future is used so entries never
// expire and the output is always the same.
const entryExpiry int64 = 4102444800000

func main() {
	withRedis(redis62, makeBasicFixtures)

	withRedis(redis70, func(containerID string, client *redis.Client) {
		makeCollectionFixture(containerID, client, "redis_70_collections")
		makeStreamFixture(containerID, client, "redis_70_stream")
		makeFunctionFixture(containerID, client, "redis_70_function")
	})

	withRedis(redis72, func(containerID string, client *redis.Client) {
		makeCollectionFixture(containerID, client, "redis_72_collections")
		makeStreamFixture(containerID, client, "redis_72_stream")
	})

	withRedis(redis74, func(containerID string, client *redis.Client) {
		makeCollectionFixture(containerID, client, "redis_74_collections")
		makeHashExpiryFixture(containerID, client, "redis_74_hash_expiry")
	})

	withRedis(redis84, func(containerID string, client *redis.Client) {
		makeCollectionFixture(containerID, client, "redis_84_collections")
		makeHashExpiryFixture(containerID, client, "redis_84_hash_expiry")
	})

	withRedis(redis84, func(containerID string, client *redis.Client) {
		if err := client.ClusterAddSlotsRange(0, 16383).Err(); err != nil {
			panic(err)
		}

		if err := waitUntil(func() error { return checkCluster(client) }); err != nil {
			panic(err)
		}

		makeRDB(containerID, client, "redis_84_cluster", func(pipe redis.Pipeliner) error {
			pipe.Set("a", "1", 0)
			pipe.Set("b", "2", 0)

			return nil
		})
	}, "--cluster-enabled", "yes")

	withRedis(redis86, func(containerID string, client *redis.Client) {
		makeCollectionFixture(containerID, client, "redis_86_collections")
		makeIdempotentStreamFixture(containerID, client, "redis_86_stream", false)
	})

	withRedis(redis88, func(containerID string, client *redis.Client) {
		makeCollectionFixture(containerID, client, "redis_88_collections")
		makeIdempotentStreamFixture(containerID, client, "redis_88_stream", true)
		makeArrayFixture(containerID, client, "redis_88_array")
		makeBackLenFixture(containerID, client, "redis_88_backlen")
	})

	withRedis(redis810, func(containerID string, client *redis.Client) {
		makeCollectionFixture(containerID, client, "redis_810_collections")
		makeHashTemplateFixture(containerID, client, "redis_810_hash_template")
		makeBackLenFixture(containerID, client, "redis_810_backlen")
	})

	withRedis(redis812, func(containerID string, client *redis.Client) {
		makeCollectionFixture(containerID, client, "redis_812_collections")
		makeHashExpiryFixture(containerID, client, "redis_812_hash_expiry")
		makeIdempotentStreamFixture(containerID, client, "redis_812_stream", true)
		makeArrayFixture(containerID, client, "redis_812_array")
		makeHashTemplateFixture(containerID, client, "redis_812_hash_template")
		makeBackLenFixture(containerID, client, "redis_812_backlen")
		makeSetExpiryFixture(containerID, client, "redis_812_set_expiry")
		makeBitmapFixture(containerID, client, "redis_812_bitmap")
		makeNoEvictFixture(containerID, client, "redis_812_no_evict")
	})
}

func withRedis(image string, fn func(string, *redis.Client), args ...string) {
	port, err := freeport.GetFreePort()
	if err != nil {
		panic(err)
	}

	redisID, err := startRedisContainer(image, port, args)
	if err != nil {
		panic(err)
	}

	defer func() {
		_ = stopDockerContainer(redisID)
	}()

	client := redis.NewClient(&redis.Options{
		Addr: fmt.Sprintf("127.0.0.1:%d", port),
	})

	defer client.Close()

	if err := waitUntil(func() error { return client.Ping().Err() }); err != nil {
		panic(err)
	}

	fn(redisID, client)
}

// waitUntil retries until check returns nil.
func waitUntil(check func() error) error {
	var err error

	for i := 0; i < 50; i++ {
		if err = check(); err == nil {
			return nil
		}

		time.Sleep(100 * time.Millisecond)
	}

	return fmt.Errorf("redis is not ready: %w", err)
}

func checkCluster(client *redis.Client) error {
	info, err := client.ClusterInfo().Result()
	if err != nil {
		return fmt.Errorf("failed to get cluster info: %w", err)
	}

	if !strings.Contains(info, "cluster_state:ok") {
		return errors.New("cluster state is not ok") // nolint: goerr113
	}

	return nil
}

// withConfig changes a config while running fn and restores it afterwards, so it
// does not affect other fixtures made in the same container.
func withConfig(client *redis.Client, key, value string, fn func()) {
	original, err := client.ConfigGet(key).Result()
	if err != nil {
		panic(err)
	}

	setConfig(client, key, value)
	fn()
	setConfig(client, key, original[1].(string))
}

func setConfig(client *redis.Client, key, value string) {
	if err := client.ConfigSet(key, value).Err(); err != nil {
		panic(err)
	}
}

// addSentinel adds a key to the second database, which is always the last one in
// a dump. It can only be read when all the preceding keys are read correctly.
func addSentinel(pipe redis.Pipeliner) {
	pipe.Select(1)
	pipe.Set("sentinel", "ok", 0)
	pipe.Select(0)
}

func makeCollectionFixture(containerID string, client *redis.Client, name string) {
	withConfig(client, "hash-max-listpack-value", "6000", func() {
		makeRDB(containerID, client, name, func(pipe redis.Pipeliner) error {
			integers := []interface{}{
				"0", "127", "128", "-1", "4095", "-4096", "4096", "32767", "-32768", "32768",
				"8388607", "-8388608", "8388608", "2147483647", "-2147483648", "2147483648",
				"9223372036854775807", "-9223372036854775808",
			}

			pipe.RPush("list", append([]interface{}{"a", "b", strings.Repeat("c", 100)}, integers...)...)
			// Elements bigger than 8KB are stored in plain nodes since Redis 7.2
			pipe.RPush("list_plain", "head", strings.Repeat("x", 9000), "tail")
			pipe.SAdd("set", "a", "b", "1")
			pipe.SAdd("intset", 1, 2, 3)
			pipe.ZAdd("zset",
				&redis.Z{Score: 1, Member: "integer"},
				&redis.Z{Score: -1.5, Member: "float"},
				&redis.Z{Score: math.Inf(1), Member: "inf"},
				&redis.Z{Score: math.Inf(-1), Member: "-inf"},
			)
			pipe.HSet("hash", "a", "1", "b", "-1", "6bit", "x", "12bit", strings.Repeat("y", 100),
				"32bit", strings.Repeat("z", 5000))
			pipe.Set("string", "value", 0)
			addSentinel(pipe)

			return nil
		})
	})
}

func makeStreamFixture(containerID string, client *redis.Client, name string) {
	makeRDB(containerID, client, name, func(pipe redis.Pipeliner) error {
		pipe.Do("xadd", "stream", "1-1", "a", "1")
		pipe.Do("xadd", "stream", "2-1", "b", "2")
		// The biggest sequence number requires all 64 bits
		pipe.Do("xadd", "stream", "3-18446744073709551615", "c", "3")
		pipe.Do("xgroup", "create", "stream", "group1", "0")
		pipe.Do("xgroup", "create", "stream", "group2", "$")
		pipe.Do("xreadgroup", "group", "group1", "consumer1", "count", 1, "streams", "stream", ">")
		pipe.Do("xreadgroup", "group", "group1", "consumer2", "streams", "stream", ">")
		addSentinel(pipe)

		return nil
	})
}

func makeFunctionFixture(containerID string, client *redis.Client, name string) {
	makeRDB(containerID, client, name, func(pipe redis.Pipeliner) error {
		pipe.Do("function", "load",
			"#!lua name=mylib\nredis.register_function('f', function() return 1 end)")
		addSentinel(pipe)

		return nil
	})
}

func makeHashExpiryFixture(containerID string, client *redis.Client, name string) {
	makeRDB(containerID, client, name, func(pipe redis.Pipeliner) error {
		pipe.HSet("listpack", "a", "1", "b", "2", "c", "3")
		pipe.Do("hpexpireat", "listpack", entryExpiry, "fields", 1, "a")
		pipe.Do("hpexpireat", "listpack", entryExpiry+1234, "fields", 1, "b")

		// Use a value longer than hash-max-listpack-value to force a hash table
		pipe.HSet("hashtable", "a", "1", "b", "2", "c", strings.Repeat("x", 100))
		pipe.Do("hpexpireat", "hashtable", entryExpiry, "fields", 1, "a")
		pipe.Do("hpexpireat", "hashtable", entryExpiry+1234, "fields", 1, "b")
		addSentinel(pipe)

		return nil
	})
}

// makeIdempotentStreamFixture makes a stream with idempotent producers. Entries
// are released by XNACK when nack is true, which is added in Redis 8.8.
func makeIdempotentStreamFixture(containerID string, client *redis.Client, name string, nack bool) {
	makeRDB(containerID, client, name, func(pipe redis.Pipeliner) error {
		// The biggest duration is used so messages don't expire when saving
		pipe.Do("xadd", "stream", "1-1", "a", "1", "b", "2")
		pipe.Do("xcfgset", "stream", "idmp-duration", 86400, "idmp-maxsize", 100)
		pipe.Do("xadd", "stream", "idmp", "producer1", "message1", "*", "a", "3", "b", "4")
		pipe.Do("xadd", "stream", "idmp", "producer1", "message1", "*", "a", "3", "b", "4")
		pipe.Do("xadd", "stream", "idmp", "producer2", "message2", "*", "c", "5", "c", "6")
		pipe.Do("xgroup", "create", "stream", "group", "0")
		pipe.Do("xgroup", "createconsumer", "stream", "group", "idle")
		pipe.Do("xreadgroup", "group", "group", "consumer", "streams", "stream", ">")

		if nack {
			pipe.Do("xnack", "stream", "group", "fail", "ids", 1, "1-1")
		}

		addSentinel(pipe)

		return nil
	})
}

func makeArrayFixture(containerID string, client *redis.Client, name string) {
	makeRDB(containerID, client, name, func(pipe redis.Pipeliner) error {
		pipe.Do("arset", "values", 0, "a", "1", "-1", "1.5", "-2.0", "-0.0", "0.000001", "1e5",
			"100000000000000000000.0", "9223372036854775807", "-9223372036854775808", "",
			strings.Repeat("x", 100))
		pipe.Do("armset", "sparse", 5, "a", 100000, "b", uint64(math.MaxUint64-1), "c")
		pipe.Do("arinsert", "insert", "a", "b", "c")
		addSentinel(pipe)

		return nil
	})
}

func makeHashTemplateFixture(containerID string, client *redis.Client, name string) {
	withConfig(client, "hash-min-template-entries", "2", func() {
		makeRDB(containerID, client, name, func(pipe redis.Pipeliner) error {
			pipe.HSet("listpack1", "a", "1", "b", "x")
			pipe.HSet("listpack2", "b", "y", "a", "2")
			pipe.HSet("listpack3", "c", "3", "d", "4", "10", "5")
			// Use a value longer than hash-max-listpack-value to force an array
			pipe.HSet("array", "a", "1", "b", strings.Repeat("x", 100))
			// Hashes smaller than hash-min-template-entries don't use a template
			pipe.HSet("regular", "a", "1")
			addSentinel(pipe)

			return nil
		})
	})
}

// makeBackLenFixture makes listpack entries whose size is 16383 bytes, including
// 5 bytes of the encoding header. Redis 8.8 and 8.10 encode their backlen in a
// different way.
func makeBackLenFixture(containerID string, client *redis.Client, name string) {
	withConfig(client, "hash-max-listpack-value", "20000", func() {
		makeRDB(containerID, client, name, func(pipe redis.Pipeliner) error {
			for _, n := range []int{16382, 16383, 16384} {
				pipe.HSet(fmt.Sprintf("hash%d", n), "a", strings.Repeat("x", n-5), "b", "1")
			}

			pipe.Do("xadd", "stream", "1-1", "a", strings.Repeat("x", 16383-5), "b", "1")
			addSentinel(pipe)

			return nil
		})
	})
}

func makeSetExpiryFixture(containerID string, client *redis.Client, name string) {
	makeRDB(containerID, client, name, func(pipe redis.Pipeliner) error {
		// Use a member longer than set-max-listpack-value to force a hash table
		for key, member := range map[string]string{"listpack": "c", "hashtable": strings.Repeat("x", 100)} {
			pipe.SAdd(key, "a", "1", member)
			pipe.Do("spexpireat", key, entryExpiry, "members", 1, "a")
			pipe.Do("spexpireat", key, entryExpiry+1234, "members", 1, "1")
		}

		addSentinel(pipe)

		return nil
	})
}

func makeBitmapFixture(containerID string, client *redis.Client, name string) {
	withConfig(client, "bitmap-default-roaring", "yes", func() {
		makeRDB(containerID, client, name, func(pipe redis.Pipeliner) error {
			pipe.SetBit("sparse", 0, 1)
			pipe.SetBit("sparse", 7, 1)
			pipe.SetBit("sparse", 4294967295, 1)
			// Trailing zeros are not stored in the roaring bitmap
			pipe.SetBit("trailing_zeros", 1, 1)
			pipe.SetBit("trailing_zeros", 799, 0)
			addSentinel(pipe)

			return nil
		})
	})
}

func makeNoEvictFixture(containerID string, client *redis.Client, name string) {
	makeRDB(containerID, client, name, func(pipe redis.Pipeliner) error {
		pipe.Set("a", "1", 0)
		pipe.Do("bless", "set", "a", "no-evict")
		pipe.Do("pexpireat", "a", entryExpiry)
		addSentinel(pipe)

		return nil
	})
}

func makeBasicFixtures(containerID string, client *redis.Client) {
	makeRDB(containerID, client, "quicklist", func(pipe redis.Pipeliner) error {
		var values []interface{}

		for i := 0; i < 100; i++ {
			values = append(values, fmt.Sprintf("v%d", i))
		}

		pipe.RPush("quicklist", values...)

		return nil
	})

	withConfig(client, "rdbcompression", "no", func() {
		makeRDB(containerID, client, "big_values", func(pipe redis.Pipeliner) error {
			for _, n := range []int{20, 4097, 4095, 40} {
				pipe.Set(fmt.Sprintf("%dbits", n), makeString(n), 0)
			}

			return nil
		})

		makeRDB(containerID, client, "multi_keys_with_expiry", func(pipe redis.Pipeliner) error {
			pipe.Set("a0", "0", time.Hour)
			pipe.Set("a1", "1", 0)
			pipe.Set("a2", "2", time.Minute)

			return nil
		})
	})
}

func startRedisContainer(image string, port int, args []string) (string, error) {
	log.Printf("Starting Redis container (image=%s, port=%d)", image, port)

	var out bytes.Buffer
	dockerArgs := append([]string{
		"run",
		"-d",
		"-p", fmt.Sprintf("127.0.0.1:%d:%d", port, 6379),
		image,
		"redis-server",
	}, args...)
	cmd := exec.Command("docker", dockerArgs...)
	cmd.Stdout = &out

	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("failed to run command: %w", err)
	}

	id := strings.TrimSpace(out.String())

	log.Printf("Redis container started: %s\n", id)

	return id, nil
}

func stopDockerContainer(id string) error {
	log.Printf("Stopping Docker container: %s\n", id)

	return exec.Command("docker", "rm", "-f", id).Run()
}

func makeRDB(containerID string, client *redis.Client, filename string, fn func(redis.Pipeliner) error) {
	dst := filepath.Join("fixtures", filename+".rdb")

	if fileExists(dst) {
		log.Printf("Skip because file already exists: %s\n", filename)

		return
	}

	log.Printf("Making RDB: %s\n", filename)

	if err := client.FlushAll().Err(); err != nil {
		panic(err)
	}

	if _, err := client.Pipelined(fn); err != nil {
		panic(err)
	}

	if err := client.Save().Err(); err != nil {
		panic(err)
	}

	log.Printf("Writing RDB to %s\n", dst)

	// Copy the file from the container instead of mounting a volume, because the
	// user in the container can't write to the host on rootless Docker.
	if err := exec.Command("docker", "cp", containerID+":/data/dump.rdb", dst).Run(); err != nil {
		panic(err)
	}
}

func fileExists(path string) bool {
	_, err := os.Stat(path)

	return !os.IsNotExist(err)
}

func makeString(n int) string {
	var builder strings.Builder

	for builder.Len() < n {
		for i := byte(0x21); i <= 0x7e; i++ {
			builder.WriteByte(i)

			if builder.Len() >= n {
				return builder.String()
			}
		}
	}

	return builder.String()
}
