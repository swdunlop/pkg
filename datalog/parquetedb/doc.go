// Package parquetedb implements a lazy, S3-first Parquet extensional database
// (EDB) for [swdunlop.dev/pkg/datalog].
//
// [Database] implements [datalog.Database], [datalog.PushdownDatabase],
// [datalog.CountedDatabase], and [datalog.RowEstimator], executing queries
// through four pruning tiers:
//
//  1. Partition-key and optional [Manifest] file pruning before reading footers.
//  2. Row-group min/max statistics and null-only pruning from cached footers.
//  3. Parallel Wave-2 Bloom filter, dictionary, and Page Index pruning.
//  4. Parallel Wave-3 coalesced column-page prefetch for projected/filtered columns only.
//
// Open local Parquet tables with [OpenLocal], `.zip` archives with [OpenZip], or
// remote backends (such as AWS S3 via `parquetedb/s3source`) with [OpenSources].
// Always call [Database.Close] when finished to release underlying file handles.
//
// Parquet logical types map to Datalog constants as follows: JSON columns decode
// via [datalog.ParseJSON] into [*datalog.Composite] (for objects/arrays) or typed
// JSON scalars; UTC TIMESTAMP columns format as fixed-width RFC3339 strings
// (`.000Z`, `.000000Z`, or `.000000000Z` matching the column unit) so byte-wise
// string range comparisons match chronological order when literals use matching
// fractional width (or use numeric epoch timestamps / `@time_diff`).
package parquetedb
