package watch

import (
	"unsafe"

	"github.com/armon/go-radix"
)

// posMapAt is the list length above which a bucket keeps a position index,
// so removing a ref from a popular pattern does not scan the whole list.
const posMapAt = 32

// Matcher finds every ref registered on a pattern that matches a key.
//
// Exact keys are kept in a map, so they cost one hash lookup. Prefixes are
// kept in a radix tree; matching walks the tree along the key, so the cost is
// about the key length whatever the number of prefixes.
//
// A Matcher is not safe for concurrent use. The Dispatcher owns its matcher
// and touches it from one goroutine only.
type Matcher[R comparable] struct {
	exact   map[string]*bucket[R]
	prefix  *radix.Tree // string -> *bucket[R]
	refs    int
	buckets int
}

// NewMatcher returns an empty matcher.
func NewMatcher[R comparable]() *Matcher[R] {
	return &Matcher[R]{exact: make(map[string]*bucket[R]), prefix: radix.New()}
}

// Add registers r on p. It returns false, and changes nothing, if r is
// already registered on p.
func (m *Matcher[R]) Add(p Pattern, r R) bool {
	b := m.get(p)
	if b == nil {
		b = &bucket[R]{}
		if p.Prefix {
			m.prefix.Insert(p.Key, b)
		} else {
			m.exact[p.Key] = b
		}
		m.buckets++
	} else if b.index(r) >= 0 {
		return false
	}
	b.add(r)
	m.refs++
	return true
}

// Remove unregisters r from p. It returns false if r was not registered on p.
func (m *Matcher[R]) Remove(p Pattern, r R) bool {
	b := m.get(p)
	if b == nil || !b.remove(r) {
		return false
	}
	m.refs--
	if len(b.refs) == 0 {
		if p.Prefix {
			m.prefix.Delete(p.Key)
		} else {
			delete(m.exact, p.Key)
		}
		m.buckets--
	}
	return true
}

// Match calls fn for every ref whose pattern matches key: refs on the exact
// key, then refs on each prefix of key from shortest to longest. fn must not
// modify the matcher.
func (m *Matcher[R]) Match(key []byte, fn func(R)) {
	if b := m.exact[string(key)]; b != nil {
		for _, r := range b.refs {
			fn(r)
		}
	}
	m.prefix.WalkPath(bytesView(key), func(_ string, v interface{}) bool {
		for _, r := range v.(*bucket[R]).refs {
			fn(r)
		}
		return false
	})
}

// Refs returns the number of registered refs.
func (m *Matcher[R]) Refs() int { return m.refs }

// Patterns returns the number of distinct patterns with at least one ref.
func (m *Matcher[R]) Patterns() int { return m.buckets }

func (m *Matcher[R]) get(p Pattern) *bucket[R] {
	if !p.Prefix {
		return m.exact[p.Key]
	}
	if v, ok := m.prefix.Get(p.Key); ok {
		return v.(*bucket[R])
	}
	return nil
}

// bytesView returns b as a string without copying. The radix tree only reads
// it during WalkPath and does not keep it.
func bytesView(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(&b[0], len(b))
}

// bucket is the refs registered on one pattern, in no particular order.
type bucket[R comparable] struct {
	refs []R
	pos  map[R]int // index into refs; only once len(refs) > posMapAt
}

func (b *bucket[R]) index(r R) int {
	if b.pos != nil {
		if i, ok := b.pos[r]; ok {
			return i
		}
		return -1
	}
	for i, x := range b.refs {
		if x == r {
			return i
		}
	}
	return -1
}

func (b *bucket[R]) add(r R) {
	if b.pos != nil {
		b.pos[r] = len(b.refs)
	}
	b.refs = append(b.refs, r)
	if b.pos == nil && len(b.refs) > posMapAt {
		b.pos = make(map[R]int, len(b.refs))
		for i, x := range b.refs {
			b.pos[x] = i
		}
	}
}

// remove swaps r with the last ref and shrinks the list.
func (b *bucket[R]) remove(r R) bool {
	i := b.index(r)
	if i < 0 {
		return false
	}
	last := len(b.refs) - 1
	moved := b.refs[last]
	b.refs[i] = moved
	var zero R
	b.refs[last] = zero // do not keep the removed ref reachable
	b.refs = b.refs[:last]
	if b.pos != nil {
		b.pos[moved] = i
		delete(b.pos, r)
	}
	return true
}
