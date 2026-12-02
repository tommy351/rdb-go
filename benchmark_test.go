package rdb

import (
	"bytes"
	"errors"
	"io"
	"os"
	"testing"
)

func BenchmarkParser(b *testing.B) {
	for _, name := range []string{
		"empty_database",
		"parser_filters",
		"linkedlist",
	} {
		buf, err := os.ReadFile(fixturePath(name))
		if err != nil {
			b.Fatal(err)
		}

		b.Run(name+"/Next", func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				parser := NewParser(bytes.NewReader(buf))

				for {
					_, err := parser.Next()
					if errors.Is(err, io.EOF) {
						break
					}

					if err != nil {
						b.Error(err)
					}
				}
			}
		})

		b.Run(name+"/All", func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				for _, err := range NewParser(bytes.NewReader(buf)).All() {
					if err != nil {
						b.Error(err)
					}
				}
			}
		})
	}
}
