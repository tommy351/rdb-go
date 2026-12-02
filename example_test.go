package rdb

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

func ExampleParser_All() {
	file, err := os.Open("dump.rdb")
	if err != nil {
		panic(err)
	}

	defer file.Close()

	parser := NewParser(file)

	for data, err := range parser.All() {
		if err != nil {
			panic(err)
		}

		switch data := data.(type) {
		case *StringData:
			fmt.Println(data.Key, data.Value)

		case *ListData:
			for i, value := range data.Value {
				fmt.Println(data.Key, i, value)
			}
		}
	}
}

func ExampleParser_Next() {
	file, err := os.Open("dump.rdb")
	if err != nil {
		panic(err)
	}

	defer file.Close()

	parser := NewParser(file)

	for {
		data, err := parser.Next()
		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			panic(err)
		}

		fmt.Println(data)
	}
}

func ExampleParser_keyFilter() {
	file, err := os.Open("dump.rdb")
	if err != nil {
		panic(err)
	}

	defer file.Close()

	parser := NewParser(file)

	parser.KeyFilter = func(key *DataKey) bool {
		return key.Database == 0 && strings.HasPrefix(key.Key, "foo:") && !key.Expired()
	}
}
