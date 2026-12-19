package jsonfacts_test

import (
	"context"
	"fmt"
	"testing/fstest"

	"swdunlop.dev/pkg/datalog/jsonfacts"
)

func ExampleConfig_LoadFS() {
	fsys := fstest.MapFS{
		"events.jsonl": {Data: []byte("{\"host\":\"ws01\",\"pid\":42}\n")},
	}
	cfg := jsonfacts.Config{
		Sources: []jsonfacts.Source{{
			File: "events.jsonl",
			Mappings: []jsonfacts.Mapping{{
				Predicate: "proc",
				Args:      []string{"value.host", "value.pid"},
			}},
		}},
	}
	db, err := cfg.LoadFS(context.Background(), fsys)
	if err != nil {
		panic(err)
	}
	for row, err := range db.Facts(context.Background(), "proc", 2) {
		if err != nil {
			panic(err)
		}
		fmt.Println(row[0], row[1])
	}
	// Output:
	// "ws01" 42
}
