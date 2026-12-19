package parquetedb_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/parquet-go/parquet-go"
	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/parquetedb"
)

func ExampleOpenLocal() {
	dir, err := os.MkdirTemp("", "parquetedb-example-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	type procRow struct {
		Host string `parquet:"host"`
		PID  int64  `parquet:"pid"`
	}
	if err := parquet.WriteFile(filepath.Join(dir, "procs.parquet"), []procRow{
		{Host: "ws01", PID: 100},
		{Host: "ws02", PID: 200},
	}); err != nil {
		panic(err)
	}

	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{{
			File: "procs.parquet",
			Predicates: []parquetedb.PredicateSpec{{
				Name:    "proc",
				Columns: []string{"host", "pid"},
			}},
		}},
	}
	db, err := parquetedb.OpenLocal(context.Background(), cfg, dir, parquetedb.Options{})
	if err != nil {
		panic(err)
	}
	defer db.Close()

	for row, err := range db.Query(context.Background(), "proc", datalog.String("ws01"), datalog.Variable("PID")) {
		if err != nil {
			panic(err)
		}
		fmt.Println(row[0], row[1])
	}
	// Output:
	// "ws01" 100
}
