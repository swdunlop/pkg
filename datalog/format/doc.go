// Package format implements canonical formatting for Datalog source code,
// modeled after Go's go/format package.
//
// # Usage
//
// Format a byte slice or string with [Source] or [String]:
//
//	out, err := format.Source(src)
//
// Both functions validate the input against the full Datalog grammar (matching
// [swdunlop.dev/pkg/datalog/syntax]) and return a positioned error if the input
// is not valid Datalog. Formatting is deterministic and idempotent: formatting
// already-formatted source produces identical bytes.
//
// # Canonical Style
//
//   - Indentation uses tab characters (`\t`), Unix LF line endings, and a single
//     trailing newline (empty or whitespace-only inputs format to empty).
//   - Leading and trailing blank lines are stripped; runs of multiple blank
//     lines collapse to a single blank line.
//   - Plain `%` comments, trailing inline comments, and `%%` doc comments are
//     preserved (without altering `%%` doc-comment attachment to statements).
//   - Anonymous variables preserve whichever spelling (`?` or `_`) the author wrote.
//   - Destructuring patterns (`{...}`, `[...]`), named arguments, arithmetic
//     expressions, `.lattice`, `.include`, aggregates, and queries are formatted
//     without desugaring.
//   - Rules with a single body atom and no inner comments stay on one line when
//     they fit within 80 columns; multi-atom or longer rules put each body atom
//     on its own tab-indented line.
//   - Contiguous runs of same-predicate facts with arity >= 2 have their columns
//     aligned into a clean table.
package format
