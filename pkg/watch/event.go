// Package watch matches committed writes against key and prefix watches and
// hands each match to the subscriber that registered the watch.
//
// A Dispatcher consumes Batches in LSN order. Each Batch is one committed WAL
// record (or one committed transaction): its events become visible to
// subscribers together, never in part.
package watch

import (
	"github.com/ankur-anand/unisondb/schemas/logrecord"
)

// Event is one key that changed.
type Event struct {
	LSN       uint64
	Key       []byte
	Op        logrecord.LogOperationType
	EntryType logrecord.LogEntryType
}

// Batch is the events of one committed WAL record or transaction. All its
// events share its LSN.
//
// The dispatcher and subscribers keep pointers into Events, so a Batch must
// not be modified after it is sent to a Dispatcher.
type Batch struct {
	LSN    uint64
	Events []Event
}

// Pattern is what a watch matches: one exact key, or every key that starts
// with a prefix. The empty prefix matches every key in the namespace.
type Pattern struct {
	Key    string
	Prefix bool
}

// Exact returns a pattern that matches only key.
func Exact(key string) Pattern { return Pattern{Key: key} }

// Prefix returns a pattern that matches every key starting with prefix.
func Prefix(prefix string) Pattern { return Pattern{Key: prefix, Prefix: true} }

// Matches reports whether key matches p.
func (p Pattern) Matches(key []byte) bool {
	if p.Prefix {
		return len(key) >= len(p.Key) && string(key[:len(p.Key)]) == p.Key
	}
	return string(key) == p.Key
}
