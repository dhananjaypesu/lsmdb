// Package iter defines the cursor interface shared by every source the engine
// can read from: the memtable, an on-disk table, or a merge of several.
package iter

// Iterator is a forward cursor over records sorted by internal key.
//
// The positioning methods return false when the cursor moves past the end.
// Err must be checked after a false return to tell "exhausted" from "failed",
// since an on-disk iterator can fail mid-scan on a read error.
type Iterator interface {
	// First positions at the smallest record.
	First() bool
	// Seek positions at the first record with an internal key >= target.
	Seek(target []byte) bool
	// Next advances one record.
	Next() bool
	// Key returns the current internal key. Only valid while positioned.
	Key() []byte
	// Value returns the current value. Only valid while positioned.
	Value() []byte
	// Err reports any error encountered while iterating.
	Err() error
	// Close releases resources.
	Close() error
}
