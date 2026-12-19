package syntax_test

import (
	"fmt"

	"swdunlop.dev/pkg/datalog/syntax"
)

func ExampleParseAll() {
	rs, err := syntax.ParseAll(`
.lattice dist(node, min(hops)).
dist(N, 0) :- seed(N).
dist(Dst, D2) :- dist(Src, D1), edge(Src, Dst, W), D2 is D1 + W.
dist("d", Hops)?
`)
	if err != nil {
		panic(err)
	}
	fmt.Printf("lattices=%d rules=%d queries=%d\n", len(rs.Lattices), len(rs.Rules), len(rs.Queries))
	// Output:
	// lattices=1 rules=2 queries=1
}
