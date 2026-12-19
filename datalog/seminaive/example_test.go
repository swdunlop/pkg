package seminaive_test

import (
	"context"
	"fmt"
	"sort"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/seminaive"
	"swdunlop.dev/pkg/datalog/syntax"
)

func ExampleEngine_Compile() {
	b := memory.NewBuilder()
	for p := int64(1); p <= 25; p++ {
		_ = b.AddFact(datalog.Fact{
			Name: "conn",
			Terms: []datalog.Constant{
				datalog.String("10.0.0.5"),
				datalog.Integer(50000 + p),
				datalog.String("10.0.0.9"),
				datalog.Integer(p),
				datalog.String("tcp"),
			},
		})
	}

	// Mirrors the port_scan example in README.md.
	rs, err := syntax.ParseAll(`
%% Number of distinct destination ports observed from Src to Dst.
src_dst_port(Src, Dst, Port) :- conn(Src, ?, Dst, Port, ?).
port_count(Src, Dst, PortCount) :- PortCount = count : src_dst_port(Src, Dst, ?).

%% A source address probed many distinct ports on one target within
%% the window. PortCount is the number of distinct destination ports.
port_scan(Src, Dst, PortCount) :-
    port_count(Src, Dst, PortCount),
    PortCount > 20.
`)
	if err != nil {
		panic(err)
	}

	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		panic(err)
	}
	out, err := tr.Transform(context.Background(), b.Build())
	if err != nil {
		panic(err)
	}

	var lines []string
	for row, err := range out.Facts(context.Background(), "port_scan", 3) {
		if err != nil {
			panic(err)
		}
		lines = append(lines, fmt.Sprintf("%s -> %s (%v ports)", row[0], row[1], row[2]))
	}
	sort.Strings(lines)
	for _, line := range lines {
		fmt.Println(line)
	}
	// Output:
	// "10.0.0.5" -> "10.0.0.9" (25 ports)
}
