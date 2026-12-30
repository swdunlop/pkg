package format_test

import (
	"fmt"
	"log"

	"swdunlop.dev/pkg/datalog/format"
)

func ExampleSource() {
	src := []byte(`
parent("tom","bob").
parent("alice","tom").

ancestor(X,Y):-parent(X,Y).
ancestor(X,Y):-parent(X,Z),ancestor(Z,Y).
`)
	out, err := format.Source(src)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Print(string(out))
	// Output:
	// parent("tom",   "bob").
	// parent("alice", "tom").
	//
	// ancestor(X, Y) :- parent(X, Y).
	// ancestor(X, Y) :-
	// 	parent(X, Z),
	// 	ancestor(Z, Y).
}
