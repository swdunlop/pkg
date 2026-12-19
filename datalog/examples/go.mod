module swdunlop.dev/pkg/datalog/examples

go 1.26.0

require (
	gopkg.in/yaml.v3 v3.0.1
	swdunlop.dev/pkg/datalog v0.0.0
	swdunlop.dev/pkg/datalog/parquetedb v0.0.0
)

require (
	github.com/andybalholm/brotli v1.3.0 // indirect
	github.com/expr-lang/expr v1.17.8 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/compress v1.21.0 // indirect
	github.com/parquet-go/bitpack v1.1.1 // indirect
	github.com/parquet-go/jsonlite v1.5.7 // indirect
	github.com/parquet-go/parquet-go v0.34.0 // indirect
	github.com/pierrec/lz4/v4 v4.1.35 // indirect
	github.com/twpayne/go-geom v1.6.1 // indirect
	golang.org/x/sys v0.48.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

// Until swdunlop.dev/pkg/datalog is published; then require its version and drop this.
replace swdunlop.dev/pkg/datalog => ..

replace swdunlop.dev/pkg/datalog/parquetedb => ../parquetedb
