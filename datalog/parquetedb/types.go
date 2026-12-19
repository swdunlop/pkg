package parquetedb

import (
	"cmp"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
	"swdunlop.dev/pkg/datalog"
)

// Fixed-width UTC RFC3339 layouts so lexicographic string ordering matches
// chronological order AND time.Parse(time.RFC3339Nano, ...) (used by
// seminaive.TimeDiff) accepts every formatted timestamp.
const (
	tsLayoutMillis = "2006-01-02T15:04:05.000Z"
	tsLayoutMicros = "2006-01-02T15:04:05.000000Z"
	tsLayoutNanos  = "2006-01-02T15:04:05.000000000Z"
)

type colKind int

const (
	kindBool colKind = iota
	kindInt32
	kindInt64
	kindUint32
	kindUint64
	kindFloat32
	kindFloat64
	kindString
	kindJSON
	kindBytes
	kindTimestampMillis
	kindTimestampMicros
	kindTimestampNanos
	kindDate
	kindUUID
)

type columnInfo struct {
	name             string // logical top-level name
	leafIndex        int    // leaf column index in parquet.File / RowGroup.ColumnChunks()
	kind             colKind
	parquetTyp       parquet.Type
	repeated         bool // true for LIST<T> / repeated columns
	optional         bool // true when MaxDefinitionLevel() > 0 (column may contain NULLs)
	maxDefLevel      int  // leaf MaxDefinitionLevel()
	elemNullDefLevel int  // for LIST<T>, definition level representing a NULL element inside a non-null list (-1 if elements are required)
	missing          bool // true when column is absent in a drifted partition file (synthesizes Null)
	termType         datalog.TermType
}

func classifyColumn(name string, leafIndex int, col *parquet.Column, repeated bool, elemNullDefLevel int) (columnInfo, error) {
	typ := col.Type()
	lt := typ.LogicalType()
	phys := typ.Kind()

	ci := columnInfo{
		name:             name,
		leafIndex:        leafIndex,
		parquetTyp:       typ,
		repeated:         repeated,
		optional:         col.MaxDefinitionLevel() > 0,
		maxDefLevel:      col.MaxDefinitionLevel(),
		elemNullDefLevel: elemNullDefLevel,
	}

	if lt != nil && lt.Value != nil {
		switch v := lt.Value.(type) {
		case *format.StringType, *format.EnumType:
			ci.kind = kindString
			ci.termType = datalog.TermString
			return ci, nil
		case *format.JsonType:
			// Parquet JSON columns can hold objects, arrays, or JSON scalars
			// (strings, numbers, booleans, null — e.g. polymorphic registry values),
			// so declare TermAny while decoding values via datalog.ParseJSON.
			ci.kind = kindJSON
			ci.termType = datalog.TermAny
			return ci, nil
		case *format.IntType:
			if v.IsSigned {
				if phys == parquet.Int32 {
					ci.kind = kindInt32
				} else {
					ci.kind = kindInt64
				}
				ci.termType = datalog.TermInteger
			} else {
				if phys == parquet.Int32 {
					ci.kind = kindUint32
				} else {
					ci.kind = kindUint64
				}
				ci.termType = datalog.TermUint
			}
			return ci, nil
		case *format.TimestampType:
			if !v.IsAdjustedToUTC {
				return columnInfo{}, fmt.Errorf("column %q: unsupported non-UTC TIMESTAMP (IsAdjustedToUTC=false)", name)
			}
			switch v.Unit.Value.(type) {
			case *format.MilliSeconds:
				ci.kind = kindTimestampMillis
			case *format.MicroSeconds:
				ci.kind = kindTimestampMicros
			default:
				ci.kind = kindTimestampNanos
			}
			ci.termType = datalog.TermString
			return ci, nil
		case *format.DateType:
			ci.kind = kindDate
			ci.termType = datalog.TermString
			return ci, nil
		case *format.UUIDType:
			ci.kind = kindUUID
			ci.termType = datalog.TermString
			return ci, nil
		case *format.DecimalType:
			return columnInfo{}, fmt.Errorf("column %q: unsupported Parquet DECIMAL(%d,%d) logical type", name, v.Precision, v.Scale)
		case *format.Float16Type:
			return columnInfo{}, fmt.Errorf("column %q: unsupported Parquet FLOAT16 logical type", name)
		case *format.TimeType:
			return columnInfo{}, fmt.Errorf("column %q: unsupported Parquet TIME logical type", name)
		}
	}

	switch phys {
	case parquet.Boolean:
		ci.kind = kindBool
		ci.termType = datalog.TermBool
	case parquet.Int32:
		ci.kind = kindInt32
		ci.termType = datalog.TermInteger
	case parquet.Int64:
		ci.kind = kindInt64
		ci.termType = datalog.TermInteger
	case parquet.Int96:
		return columnInfo{}, fmt.Errorf("column %q: unsupported legacy Parquet INT96 physical type", name)
	case parquet.Float:
		ci.kind = kindFloat32
		ci.termType = datalog.TermFloat
	case parquet.Double:
		ci.kind = kindFloat64
		ci.termType = datalog.TermFloat
	case parquet.ByteArray, parquet.FixedLenByteArray:
		ci.kind = kindBytes
		ci.termType = datalog.TermString
	default:
		return columnInfo{}, fmt.Errorf("column %q: unsupported Parquet physical type %v", name, phys)
	}
	return ci, nil
}

// valueToConstant converts a Parquet Value into a typed datalog.Constant.
func (ci columnInfo) valueToConstant(v parquet.Value) datalog.Constant {
	if v.IsNull() {
		return datalog.Null{}
	}
	switch ci.kind {
	case kindBool:
		return datalog.Bool(v.Boolean())
	case kindInt32:
		return datalog.Integer(int64(v.Int32()))
	case kindInt64:
		return datalog.Integer(v.Int64())
	case kindUint32:
		return datalog.Uint(uint64(uint32(v.Int32())))
	case kindUint64:
		return datalog.Uint(uint64(v.Int64()))
	case kindFloat32:
		return datalog.Float(float64(v.Float()))
	case kindFloat64:
		return datalog.Float(v.Double())
	case kindString:
		return datalog.String(v.ByteArray())
	case kindJSON:
		b := v.ByteArray()
		if c, err := datalog.ParseJSON(b); err == nil {
			return c
		}
		return datalog.String(b)
	case kindBytes:
		b := v.ByteArray()
		if utf8.Valid(b) {
			return datalog.String(b)
		}
		return datalog.String(hex.EncodeToString(b))
	case kindTimestampMillis:
		return datalog.String(time.UnixMilli(v.Int64()).UTC().Format(tsLayoutMillis))
	case kindTimestampMicros:
		return datalog.String(time.UnixMicro(v.Int64()).UTC().Format(tsLayoutMicros))
	case kindTimestampNanos:
		return datalog.String(time.Unix(0, v.Int64()).UTC().Format(tsLayoutNanos))
	case kindDate:
		t := time.Unix(int64(v.Int32())*86400, 0).UTC()
		return datalog.String(t.Format("2006-01-02"))
	case kindUUID:
		return datalog.String(formatUUID(v.ByteArray()))
	default:
		return datalog.String(v.String())
	}
}

func formatUUID(b []byte) string {
	if len(b) != 16 {
		return hex.EncodeToString(b)
	}
	var dst [36]byte
	hex.Encode(dst[0:8], b[0:4])
	dst[8] = '-'
	hex.Encode(dst[9:13], b[4:6])
	dst[13] = '-'
	hex.Encode(dst[14:18], b[6:8])
	dst[18] = '-'
	hex.Encode(dst[19:23], b[8:10])
	dst[23] = '-'
	hex.Encode(dst[24:36], b[10:16])
	return string(dst[:])
}

func parseUUID(s string) ([]byte, bool) {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return nil, false
	}
	// Canonical UUIDs emitted by formatUUID are lowercase; reject uppercase
	// so Bloom/stat lookups match exact Datalog string equality semantics.
	for i := range len(s) {
		c := s[i]
		if c >= 'A' && c <= 'F' {
			return nil, false
		}
	}
	raw := make([]byte, 16)
	parts := [][2]int{{0, 8}, {9, 13}, {14, 18}, {19, 23}, {24, 36}}
	off := 0
	for _, p := range parts {
		n, err := hex.Decode(raw[off:], []byte(s[p[0]:p[1]]))
		if err != nil {
			return nil, false
		}
		off += n
	}
	return raw, off == 16
}

// constantToParquetValue converts a datalog.Constant into a parquet.Value of
// this column's physical type for Bloom filter / dictionary / stats checks.
// Returns (zero, false) if c cannot match any value of this column's type.
func (ci columnInfo) constantToParquetValue(c datalog.Constant) (parquet.Value, bool) {
	if _, isNull := c.(datalog.Null); isNull {
		return parquet.NullValue(), true
	}
	switch ci.kind {
	case kindBool:
		b, ok := c.(datalog.Bool)
		if !ok {
			return parquet.Value{}, false
		}
		return parquet.BooleanValue(bool(b)), true

	case kindInt32:
		i, ok := constantAsExactInt64(c)
		if !ok || i < math.MinInt32 || i > math.MaxInt32 {
			return parquet.Value{}, false
		}
		return parquet.Int32Value(int32(i)), true

	case kindInt64:
		i, ok := constantAsExactInt64(c)
		if !ok {
			return parquet.Value{}, false
		}
		return parquet.Int64Value(i), true

	case kindUint32:
		u, ok := constantAsExactUint64(c)
		if !ok || u > math.MaxUint32 {
			return parquet.Value{}, false
		}
		return parquet.Int32Value(int32(uint32(u))), true

	case kindUint64:
		u, ok := constantAsExactUint64(c)
		if !ok {
			return parquet.Value{}, false
		}
		return parquet.Int64Value(int64(u)), true

	case kindFloat32:
		f, ok := constantAsFloat64(c)
		if !ok {
			return parquet.Value{}, false
		}
		f32 := float32(f)
		if float64(f32) != f {
			return parquet.Value{}, false
		}
		return parquet.FloatValue(f32), true

	case kindFloat64:
		f, ok := constantAsFloat64(c)
		if !ok {
			return parquet.Value{}, false
		}
		return parquet.DoubleValue(f), true

	case kindString:
		s, ok := c.(datalog.String)
		if !ok {
			return parquet.Value{}, false
		}
		return parquet.ByteArrayValue([]byte(s)), true

	case kindJSON:
		// Raw JSON bytes in Bloom filters / statistics depend on writer
		// formatting and key ordering, not canonical parsed values.
		return parquet.Value{}, false

	case kindBytes:
		s, ok := c.(datalog.String)
		if !ok {
			return parquet.Value{}, false
		}
		return parquet.ByteArrayValue([]byte(s)), true

	case kindTimestampMillis, kindTimestampMicros, kindTimestampNanos:
		s, ok := c.(datalog.String)
		if !ok {
			return parquet.Value{}, false
		}
		t, err := parseTimestamp(string(s))
		if err != nil {
			return parquet.Value{}, false
		}
		switch ci.kind {
		case kindTimestampMillis:
			if t.Nanosecond()%1e6 != 0 {
				return parquet.Value{}, false
			}
			return parquet.Int64Value(t.UnixMilli()), true
		case kindTimestampMicros:
			if t.Nanosecond()%1e3 != 0 {
				return parquet.Value{}, false
			}
			return parquet.Int64Value(t.UnixMicro()), true
		default:
			return parquet.Int64Value(t.UnixNano()), true
		}

	case kindDate:
		s, ok := c.(datalog.String)
		if !ok {
			return parquet.Value{}, false
		}
		t, err := time.Parse("2006-01-02", string(s))
		if err != nil {
			return parquet.Value{}, false
		}
		return parquet.Int32Value(int32(t.Unix() / 86400)), true

	case kindUUID:
		s, ok := c.(datalog.String)
		if !ok {
			return parquet.Value{}, false
		}
		raw, ok := parseUUID(string(s))
		if !ok {
			return parquet.Value{}, false
		}
		return parquet.FixedLenByteArrayValue(raw), true
	}
	return parquet.Value{}, false
}

// decodeStatBytes converts raw Parquet Statistics MinValue/MaxValue bytes
// into a typed datalog.Constant.
func (ci columnInfo) decodeStatBytes(b []byte) (datalog.Constant, bool) {
	if len(b) == 0 && ci.kind != kindString && ci.kind != kindBytes {
		return nil, false
	}
	switch ci.kind {
	case kindBool:
		if len(b) < 1 {
			return nil, false
		}
		return datalog.Bool(b[0] != 0), true
	case kindInt32:
		if len(b) != 4 {
			return nil, false
		}
		return datalog.Integer(int64(int32(binary.LittleEndian.Uint32(b)))), true
	case kindInt64:
		if len(b) != 8 {
			return nil, false
		}
		return datalog.Integer(int64(binary.LittleEndian.Uint64(b))), true
	case kindUint32:
		if len(b) != 4 {
			return nil, false
		}
		return datalog.Uint(uint64(binary.LittleEndian.Uint32(b))), true
	case kindUint64:
		if len(b) != 8 {
			return nil, false
		}
		return datalog.Uint(binary.LittleEndian.Uint64(b)), true
	case kindFloat32:
		if len(b) != 4 {
			return nil, false
		}
		f := math.Float32frombits(binary.LittleEndian.Uint32(b))
		if math.IsNaN(float64(f)) {
			return nil, false
		}
		return datalog.Float(float64(f)), true
	case kindFloat64:
		if len(b) != 8 {
			return nil, false
		}
		f := math.Float64frombits(binary.LittleEndian.Uint64(b))
		if math.IsNaN(f) {
			return nil, false
		}
		return datalog.Float(f), true
	case kindString:
		return datalog.String(b), true
	case kindJSON:
		// Raw JSON byte ordering does not match parsed JSON value ordering.
		return nil, false
	case kindBytes:
		if utf8.Valid(b) {
			return datalog.String(b), true
		}
		// Non-UTF8 stats are encoded as raw bytes; hex string order does not
		// match raw byte order so skip stat decoding for raw non-UTF8 bytes.
		return nil, false
	case kindTimestampMillis:
		if len(b) != 8 {
			return nil, false
		}
		v := int64(binary.LittleEndian.Uint64(b))
		t := time.UnixMilli(v).UTC()
		if yr := t.Year(); yr < 0 || yr > 9999 {
			return nil, false
		}
		return datalog.String(t.Format(tsLayoutMillis)), true
	case kindTimestampMicros:
		if len(b) != 8 {
			return nil, false
		}
		v := int64(binary.LittleEndian.Uint64(b))
		t := time.UnixMicro(v).UTC()
		if yr := t.Year(); yr < 0 || yr > 9999 {
			return nil, false
		}
		return datalog.String(t.Format(tsLayoutMicros)), true
	case kindTimestampNanos:
		if len(b) != 8 {
			return nil, false
		}
		v := int64(binary.LittleEndian.Uint64(b))
		t := time.Unix(0, v).UTC()
		if yr := t.Year(); yr < 0 || yr > 9999 {
			return nil, false
		}
		return datalog.String(t.Format(tsLayoutNanos)), true
	case kindDate:
		if len(b) != 4 {
			return nil, false
		}
		v := int32(binary.LittleEndian.Uint32(b))
		t := time.Unix(int64(v)*86400, 0).UTC()
		if yr := t.Year(); yr < 0 || yr > 9999 {
			return nil, false
		}
		return datalog.String(t.Format("2006-01-02")), true
	case kindUUID:
		if len(b) != 16 {
			return nil, false
		}
		return datalog.String(formatUUID(b)), true
	}
	return nil, false
}

// statsUsable reports whether row-group statistics on this column have reliable
// type-defined min/max ordering (avoiding deprecated signed-only Min/Max for
// strings and unsigned integers).
func (ci columnInfo) statsMinMax(meta *format.FileMetaData, stats *format.Statistics) (minC, maxC datalog.Constant, ok bool) {
	if stats == nil {
		return nil, nil, false
	}
	// Prefer MinValue/MaxValue (always ordered by TYPE_DEFINED_ORDER).
	minB, maxB := stats.MinValue, stats.MaxValue
	if minB == nil || maxB == nil {
		// Fall back to legacy Min/Max ONLY for signed integers / floats / bools
		// where signed order == type-defined order.
		switch ci.kind {
		case kindBool, kindInt32, kindInt64, kindFloat32, kindFloat64,
			kindTimestampMillis, kindTimestampMicros, kindTimestampNanos, kindDate:
			minB, maxB = stats.Min, stats.Max
		default:
			return nil, nil, false
		}
	}
	if minB == nil || maxB == nil {
		return nil, nil, false
	}
	// If ColumnOrders is present for this leaf column, ensure it is a known order.
	if meta != nil && ci.leafIndex < len(meta.ColumnOrders) && meta.ColumnOrders[ci.leafIndex].Value != nil {
		switch meta.ColumnOrders[ci.leafIndex].Value.(type) {
		case *format.TypeDefinedOrder, *format.IEEE754TotalOrder:
		default:
			return nil, nil, false
		}
	}
	minC, ok1 := ci.decodeStatBytes(minB)
	maxC, ok2 := ci.decodeStatBytes(maxB)
	if !ok1 || !ok2 {
		return nil, nil, false
	}
	return minC, maxC, true
}

func parseTimestamp(s string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC(), nil
	}
	return time.Parse(time.RFC3339, s)
}

func constantAsExactInt64(c datalog.Constant) (int64, bool) {
	switch v := c.(type) {
	case datalog.Integer:
		return int64(v), true
	case datalog.Uint:
		if uint64(v) <= math.MaxInt64 {
			return int64(v), true
		}
		return 0, false
	case datalog.Float:
		f := float64(v)
		if f >= -9223372036854775808.0 && f < 9223372036854775808.0 {
			i := int64(f)
			if float64(i) == f {
				return i, true
			}
		}
		return 0, false
	}
	return 0, false
}

func constantAsExactUint64(c datalog.Constant) (uint64, bool) {
	switch v := c.(type) {
	case datalog.Uint:
		return uint64(v), true
	case datalog.Integer:
		if v >= 0 {
			return uint64(v), true
		}
		return 0, false
	case datalog.Float:
		f := float64(v)
		if f >= 0 && f < 18446744073709551616.0 {
			u := uint64(f)
			if float64(u) == f {
				return u, true
			}
		}
		return 0, false
	}
	return 0, false
}

func constantAsFloat64(c datalog.Constant) (float64, bool) {
	switch v := c.(type) {
	case datalog.Float:
		if math.IsNaN(float64(v)) {
			return 0, false
		}
		return float64(v), true
	case datalog.Integer:
		return float64(v), true
	case datalog.Uint:
		return float64(v), true
	}
	return 0, false
}

// constantsEqual tests Datalog semantic equality between two constants (including
// cross-type Integer/Uint/Float equality matching seminaive's Dict/compareValues).
func constantsEqual(a, b datalog.Constant) bool {
	if a == b {
		return true
	}
	// Handle NaN == NaN (interned identity) and cross-type numeric equality.
	if fa, ok := a.(datalog.Float); ok {
		if fb, ok := b.(datalog.Float); ok && math.IsNaN(float64(fa)) && math.IsNaN(float64(fb)) {
			return true
		}
	}
	if ca, ok := a.(*datalog.Composite); ok {
		if cb, ok := b.(*datalog.Composite); ok {
			return ca.Canonical() == cb.Canonical()
		}
		return false
	}
	if c, ok := compareConstants(a, b); ok {
		return c == 0
	}
	return false
}

// compareConstants compares two datalog.Constants using the exact ordering rules
// of seminaive (exact int64/uint64/float64 numeric comparison, byte-wise string
// comparison, NaN unordered).
func compareConstants(a, b datalog.Constant) (int, bool) {
	switch l := a.(type) {
	case datalog.Integer:
		switch r := b.(type) {
		case datalog.Integer:
			return cmp.Compare(l, r), true
		case datalog.Uint:
			if l < 0 {
				return -1, true
			}
			return cmp.Compare(uint64(l), uint64(r)), true
		case datalog.Float:
			if math.IsNaN(float64(r)) {
				return 0, false
			}
			return compareInt64Float64(int64(l), float64(r)), true
		}
	case datalog.Uint:
		switch r := b.(type) {
		case datalog.Uint:
			return cmp.Compare(l, r), true
		case datalog.Integer:
			if r < 0 {
				return 1, true
			}
			return cmp.Compare(uint64(l), uint64(r)), true
		case datalog.Float:
			if math.IsNaN(float64(r)) {
				return 0, false
			}
			return compareUint64Float64(uint64(l), float64(r)), true
		}
	case datalog.Float:
		if math.IsNaN(float64(l)) {
			return 0, false
		}
		switch r := b.(type) {
		case datalog.Float:
			if math.IsNaN(float64(r)) {
				return 0, false
			}
			return cmp.Compare(l, r), true
		case datalog.Integer:
			return -compareInt64Float64(int64(r), float64(l)), true
		case datalog.Uint:
			return -compareUint64Float64(uint64(r), float64(l)), true
		}
	case datalog.String:
		if r, ok := b.(datalog.String); ok {
			return strings.Compare(string(l), string(r)), true
		}
	case datalog.Bool:
		if r, ok := b.(datalog.Bool); ok {
			switch {
			case !bool(l) && bool(r):
				return -1, true
			case bool(l) && !bool(r):
				return 1, true
			default:
				return 0, true
			}
		}
	}
	return 0, false
}

func isNaNConstant(c datalog.Constant) bool {
	f, ok := c.(datalog.Float)
	return ok && math.IsNaN(float64(f))
}

func compareInt64Float64(l int64, r float64) int {
	rFloor := math.Floor(r)
	if rFloor >= -9223372036854775808.0 && rFloor < 9223372036854775808.0 {
		ri := int64(rFloor)
		switch {
		case l < ri:
			return -1
		case l > ri:
			return 1
		default:
			if r > rFloor {
				return -1
			}
			return 0
		}
	}
	if r < 0 {
		return 1
	}
	return -1
}

func compareUint64Float64(l uint64, r float64) int {
	if r < 0 {
		return 1
	}
	if r >= 18446744073709551616.0 {
		return -1
	}
	rFloor := math.Floor(r)
	ru := uint64(rFloor)
	switch {
	case l < ru:
		return -1
	case l > ru:
		return 1
	default:
		if r > rFloor {
			return -1
		}
		return 0
	}
}

// prefixUpperBound returns the smallest string strictly greater than every
// string starting with prefix, or ("", false) if prefix is empty or all 0xFF.
func prefixUpperBound(prefix string) (string, bool) {
	if prefix == "" {
		return "", false
	}
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return string(b[:i+1]), true
		}
	}
	return "", false
}

// resolveColumn finds a Parquet leaf column by top-level name (supporting both
// plain scalar columns like "path" and Parquet LIST columns like
// "members.list.element" or repeated columns "members").
func resolveColumn(root *parquet.Column, name string) (columnInfo, error) {
	// Search direct children of root by name.
	var target *parquet.Column
	for _, child := range root.Columns() {
		if child.Name() == name {
			target = child
			break
		}
	}
	if target == nil {
		return columnInfo{}, fmt.Errorf("column %q not found in Parquet schema", name)
	}
	if target.Leaf() {
		return classifyColumn(name, target.Index(), target, target.MaxRepetitionLevel() > 0, -1)
	}
	// Unwrap standard Parquet LIST<T> group (e.g., list.element) if it has a single leaf.
	var leaves []*parquet.Column
	var walk func(c *parquet.Column)
	walk = func(c *parquet.Column) {
		if c.Leaf() {
			leaves = append(leaves, c)
			return
		}
		for _, ch := range c.Columns() {
			walk(ch)
		}
	}
	walk(target)
	if len(leaves) != 1 {
		return columnInfo{}, fmt.Errorf("column %q is a nested group with %d leaf columns (expected 1)", name, len(leaves))
	}
	leaf := leaves[0]
	elemNullDef := -1
	if leaf.MaxRepetitionLevel() > 0 && leaf.Optional() {
		// In a 3-level Parquet LIST<T> with an optional element leaf,
		// MaxDefinitionLevel() is a non-null element, MaxDefinitionLevel()-1 is
		// a NULL element inside a non-null list, and lower levels represent an
		// empty or NULL list.
		elemNullDef = leaf.MaxDefinitionLevel() - 1
	}
	return classifyColumn(name, leaf.Index(), leaf, leaf.MaxRepetitionLevel() > 0, elemNullDef)
}
