# LDBC FinBench Datalog Benchmark

This example translates financial fraud, cycle detection, and multi-hop transfer queries inspired by [LDBC FinBench](https://ldbcouncil.org/benchmarks/finbench/) into Datalog rules evaluated by `swdunlop.dev/pkg/datalog/seminaive`.

## Running the Tests & Benchmarks

From the repository root:

```
go -C examples test -v ./finbench/
go -C examples test -bench=. -benchmem ./finbench/
```
