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
	redis62 = "redis:6.2.14-alpine" // RDB 9
	redis70 = "redis:7.0.15-alpine" // RDB 10
	redis72 = "redis:7.2.4-alpine"  // RDB 11
	redis74 = "redis:7.4.0-alpine"  // RDB 12
	redis84 = "redis:8.4.0-alpine"  // RDB 12
)

// 2100-01-01T00:00:00Z. A fixed time in the far future is used so fields never
// expire and the output is always the same.
const fieldExpiry int64 = 4102444800000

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
		pipe.Do("hpexpireat", "listpack", fieldExpiry, "fields", 1, "a")
		pipe.Do("hpexpireat", "listpack", fieldExpiry+1234, "fields", 1, "b")

		// Use a value longer than hash-max-listpack-value to force a hash table
		pipe.HSet("hashtable", "a", "1", "b", "2", "c", strings.Repeat("x", 100))
		pipe.Do("hpexpireat", "hashtable", fieldExpiry, "fields", 1, "a")
		pipe.Do("hpexpireat", "hashtable", fieldExpiry+1234, "fields", 1, "b")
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
