package parquetedb

import (
	"fmt"

	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
)

// maxArity mirrors internal/interned.MaxFactArity (16). Parquet tables wider
// than 16 columns must be exposed through narrow virtual predicates.
const maxArity = 16

// Config defines how one or more Parquet files (or partitioned file sets) map
// to Datalog predicates.
type Config struct {
	Tables []TableSpec `json:"tables" yaml:"tables"`
}

// TableSpec binds either a single Parquet file (File) or a set of partitioned
// files (Partitions + PartitionColumn) to one or more Datalog predicates.
type TableSpec struct {
	// File names a single Parquet file path/key (mutually exclusive with Partitions).
	File string `json:"file,omitempty" yaml:"file,omitempty"`

	// PartitionColumn, when non-empty, names a virtual string term prepended as
	// term 0 of every predicate in this table (e.g. "host"), populated from each
	// partition's Key. Binding this term in a Datalog rule prunes non-matching
	// files before reading a single Parquet footer.
	PartitionColumn string `json:"partition_column,omitempty" yaml:"partition_column,omitempty"`

	// Partitions lists the partitioned Parquet files when PartitionColumn is set.
	// Each entry pairs a partition key (e.g. "ws01") with its file path/key.
	Partitions []PartitionEntry `json:"partitions,omitempty" yaml:"partitions,omitempty"`

	// PartitionGlob optionally discovers partitions from a local directory using
	// a pattern with a single "{key}" placeholder (e.g. "hosts/{host}/files.parquet").
	PartitionGlob string `json:"partition_glob,omitempty" yaml:"partition_glob,omitempty"`

	// Predicates defines the Datalog predicates exposed over this Parquet table.
	Predicates []PredicateSpec `json:"predicates" yaml:"predicates"`
}

// PartitionEntry maps one partition key value (e.g. a host_id) to a Parquet file.
type PartitionEntry struct {
	Key  string `json:"key" yaml:"key"`
	File string `json:"file" yaml:"file"`
}

// PredicateSpec defines one (possibly narrow virtual) Datalog predicate backed
// by a Parquet table.
type PredicateSpec struct {
	// Name is the Datalog predicate name.
	Name string `json:"name" yaml:"name"`

	// Use is optional markdown documentation surfaced in datalog.Declaration.
	Use string `json:"use,omitempty" yaml:"use,omitempty"`

	// Columns lists the Parquet column names projected into the predicate's
	// terms (after PartitionColumn, if any). If empty, all leaf columns of the
	// Parquet file are used in schema order (must not exceed MaxArity).
	Columns []string `json:"columns,omitempty" yaml:"columns,omitempty"`

	// OmitNull skips any row where at least one projected column value is NULL.
	OmitNull bool `json:"omit_null,omitempty" yaml:"omit_null,omitempty"`

	// Unnest optionally names one column in Columns that holds a Parquet LIST
	// (repeated column). Each element of the list emits a separate fact row;
	// empty/null lists emit zero rows.
	Unnest string `json:"unnest,omitempty" yaml:"unnest,omitempty"`
}

// Options configures Parquet EDB opening, caching, and concurrency.
type Options struct {
	// Cache configures the per-file rangereader.Cache (tail bytes, coalescing
	// gap, max chunk size, LRU budget).
	Cache rangereader.Options

	// MaxFileConcurrency caps concurrent file footer opens / multi-file queries.
	// Default: 16.
	MaxFileConcurrency int

	// EagerFooters, when true, opens every partition's Parquet footer during
	// OpenLocal/OpenSources/OpenZip instead of deferring partitions 1..N until
	// matched by a query. The default (false) keeps multi-partition tables lazy
	// so partition-pruned queries touch zero footers of unmatched files.
	EagerFooters bool

	// LazyTables defers opening Parquet files during OpenLocal/OpenSources/OpenZip
	// for any table whose predicates all declare explicit non-empty Columns. Those
	// tables issue zero reads until first queried; their [Database.Declarations]
	// expose named columns with [datalog.TermAny] types so named-column rules
	// resolve without I/O. Tables containing a predicate with empty Columns (whose
	// columns must be discovered from the Parquet footer) are still opened
	// concurrently during open. Ignored when EagerFooters is true.
	LazyTables bool

	// Manifest optionally provides pre-computed per-file row counts and column
	// min/max statistics so large multi-file fleets can prune non-matching
	// partition files before issuing a single cold footer GET.
	Manifest *Manifest

	// MaxZipEntryBytes caps the maximum uncompressed size of a deflated entry
	// inflated into RAM by [OpenZip]. <= 0 defaults to 256 MiB.
	MaxZipEntryBytes int64
}

func (o Options) withDefaults() Options {
	if o.MaxFileConcurrency <= 0 {
		o.MaxFileConcurrency = 16
	}
	if o.MaxZipEntryBytes <= 0 {
		o.MaxZipEntryBytes = 256 << 20
	}
	return o
}

// Validate checks static Config invariants before opening files.
func (c Config) Validate() error {
	type predKey struct {
		name  string
		arity int
	}
	seen := map[predKey]bool{}

	for ti, tbl := range c.Tables {
		isPartitioned := tbl.PartitionColumn != "" || len(tbl.Partitions) > 0 || tbl.PartitionGlob != ""
		if tbl.File != "" && isPartitioned {
			return fmt.Errorf("table %d: cannot specify both file and partition settings", ti)
		}
		if tbl.File == "" && !isPartitioned {
			return fmt.Errorf("table %d: must specify file or partitions", ti)
		}
		if isPartitioned && tbl.PartitionColumn == "" {
			return fmt.Errorf("table %d: partitioned table must specify partition_column", ti)
		}
		if len(tbl.Predicates) == 0 {
			return fmt.Errorf("table %d: must define at least one predicate", ti)
		}

		extraArity := 0
		if tbl.PartitionColumn != "" {
			extraArity = 1
		}
		for pi, p := range tbl.Predicates {
			if p.Name == "" {
				return fmt.Errorf("table %d predicate %d: name is required", ti, pi)
			}
			if len(p.Columns) > 0 {
				arity := len(p.Columns) + extraArity
				if arity > maxArity {
					return fmt.Errorf("table %d predicate %q: arity %d exceeds maximum %d", ti, p.Name, arity, maxArity)
				}
				k := predKey{p.Name, arity}
				if seen[k] {
					return fmt.Errorf("duplicate predicate %s/%d", p.Name, arity)
				}
				seen[k] = true
			}
			if p.Unnest != "" && len(p.Columns) > 0 {
				found := false
				for _, col := range p.Columns {
					if col == p.Unnest {
						found = true
						break
					}
				}
				if !found {
					return fmt.Errorf("table %d predicate %q: unnest column %q not in columns", ti, p.Name, p.Unnest)
				}
			}
		}
	}
	return nil
}
