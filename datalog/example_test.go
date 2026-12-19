package datalog_test

import (
	"fmt"

	"swdunlop.dev/pkg/datalog"
)

func ExampleComposite() {
	c, err := datalog.ParseComposite([]byte(`{"b": 1.0, "a": "ok"}`))
	if err != nil {
		panic(err)
	}
	fmt.Println(c.Canonical())
	if v, ok := c.Get("b"); ok {
		fmt.Printf("%T %v\n", v, v)
	}
	// Output:
	// {"a":"ok","b":1}
	// datalog.Integer 1
}
