# rdb-go

Parse Redis RDB dump files. This library is based on [redis-rdb-tools](https://github.com/sripathikrishnan/redis-rdb-tools).

[![GitHub tag (latest SemVer)](https://img.shields.io/github/v/tag/tommy351/rdb-go)](https://github.com/tommy351/rdb-go/releases) [![go.dev reference](https://img.shields.io/badge/go.dev-reference-007d9c?logo=go&logoColor=white)](https://pkg.go.dev/github.com/tommy351/rdb-go) ![Test](https://github.com/tommy351/rdb-go/workflows/Test/badge.svg) [![codecov](https://codecov.io/gh/tommy351/rdb-go/branch/master/graph/badge.svg)](https://codecov.io/gh/tommy351/rdb-go)

## Install

This library can be used as a package.

```sh
go get github.com/tommy351/rdb-go
```

Or as a command line tool.

```sh
go get github.com/tommy351/rdb-go/cmd/rdb
rdb path/to/dump.rdb
```

## Supported Versions

RDB versions 1 to 12 are supported, which are used by Redis up to 8.4.

- Streams and most modules are not decoded. `Parser.Next` returns `UnsupportedDataTypeError` for them, and the next key can be read by calling `Next` again. They can also be skipped with `Parser.KeyFilter`.
- Only the keys of RedisBloom bloom filters and cuckoo filters are returned.
- Functions, cluster slot info and module auxiliary data are skipped.

## Usage

Use `Parser` to iterate over a RDB dump file.

```go
import (
  rdb "github.com/tommy351/rdb-go"
)

parser := NewParser(file)

for {
  data, err := parser.Next()

  if err == io.EOF {
    break
  }

  if err != nil {
    panic(err)
  }

  // ...
}
```

See examples in the [documentation](https://pkg.go.dev/github.com/tommy351/rdb-go) or [cmd/rdb/main.go](cmd/rdb/main.go) for more details.

## License

MIT
