package memory_test

import (
	"context"
	"fmt"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
)

func ExampleBuilder() {
	b := memory.NewBuilder()
	_ = b.AddFact(datalog.Fact{
		Name:  "edge",
		Terms: []datalog.Constant{datalog.String("a"), datalog.String("b")},
	})
	_ = b.AddFact(datalog.Fact{
		Name:  "edge",
		Terms: []datalog.Constant{datalog.String("a"), datalog.String("c")},
	})
	db := b.Build()

	for row, err := range db.Query(context.Background(), "edge", datalog.String("a"), datalog.Variable("Dst")) {
		if err != nil {
			panic(err)
		}
		fmt.Println(row[0], "->", row[1])
	}
	// Output:
	// "a" -> "b"
	// "a" -> "c"
}
