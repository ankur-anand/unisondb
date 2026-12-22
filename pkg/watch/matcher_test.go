package watch

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func matchAll(m *Matcher[int], key string) []int {
	var out []int
	m.Match([]byte(key), func(r int) { out = append(out, r) })
	slices.Sort(out)
	return out
}

func TestMatcherExactAndPrefix(t *testing.T) {
	m := NewMatcher[int]()
	m.Add(Exact("orders/123"), 1)
	m.Add(Exact("orders/12"), 2)
	m.Add(Prefix("orders/"), 3)
	m.Add(Prefix("ord"), 4)
	m.Add(Prefix("orders/1234"), 5)
	m.Add(Prefix("users/"), 6)
	m.Add(Prefix(""), 7) // whole namespace

	assert.Equal(t, []int{1, 3, 4, 7}, matchAll(m, "orders/123"))
	assert.Equal(t, []int{2, 3, 4, 7}, matchAll(m, "orders/12"))
	assert.Equal(t, []int{3, 4, 5, 7}, matchAll(m, "orders/12345"))
	assert.Equal(t, []int{6, 7}, matchAll(m, "users/9"))
	assert.Equal(t, []int{7}, matchAll(m, "x"))
	assert.Equal(t, []int{7}, matchAll(m, ""))
}

func TestMatcherExactAndPrefixOnSameKey(t *testing.T) {
	m := NewMatcher[int]()
	m.Add(Exact("a/b"), 1)
	m.Add(Prefix("a/b"), 2)

	assert.Equal(t, []int{1, 2}, matchAll(m, "a/b"))
	assert.Equal(t, []int{2}, matchAll(m, "a/bc"))

	require.True(t, m.Remove(Exact("a/b"), 1))
	assert.Equal(t, []int{2}, matchAll(m, "a/b"))
}

func TestMatcherAddRemoveBookkeeping(t *testing.T) {
	m := NewMatcher[int]()
	require.True(t, m.Add(Prefix("p/"), 1))
	require.False(t, m.Add(Prefix("p/"), 1), "duplicate add")
	require.True(t, m.Add(Prefix("p/"), 2))
	require.True(t, m.Add(Exact("p/"), 1), "same ref on the exact pattern is a different registration")
	assert.Equal(t, 3, m.Refs())
	assert.Equal(t, 2, m.Patterns())

	require.False(t, m.Remove(Prefix("p/"), 9))
	require.False(t, m.Remove(Exact("nope"), 1))
	require.True(t, m.Remove(Prefix("p/"), 1))
	require.True(t, m.Remove(Prefix("p/"), 2))
	assert.Equal(t, 1, m.Refs())
	assert.Equal(t, 1, m.Patterns(), "an empty pattern is dropped")
	assert.Empty(t, matchAll(m, "p/x"))
}

// Random adds and removes over a small pattern pool, checked against brute
// force after every step. Buckets grow past posMapAt, so the position index
// is exercised too.
func TestMatcherAgreesWithBruteForce(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	var pool []Pattern
	for i := range 8 {
		key := fmt.Sprintf("t%d/u%d/", i%5, i)
		pool = append(pool, Prefix(key), Exact(key+"f"), Prefix(key[:3]))
	}
	pool = append(pool, Prefix(""))
	var keys []string
	for i := range 8 {
		keys = append(keys, fmt.Sprintf("t%d/u%d/f", i%5, i), fmt.Sprintf("t%d/u%d/g", i%5, i), fmt.Sprintf("t%d", i))
	}

	m := NewMatcher[int]()
	active := map[int]Pattern{}
	biggest := 0
	for step := range 4000 {
		id := r.IntN(3000)
		if p, ok := active[id]; ok {
			require.True(t, m.Remove(p, id))
			delete(active, id)
		} else {
			p := pool[r.IntN(len(pool))]
			require.True(t, m.Add(p, id))
			active[id] = p
		}
		if step%50 != 0 {
			continue
		}
		for _, k := range keys {
			var want []int
			for id, p := range active {
				if p.Matches([]byte(k)) {
					want = append(want, id)
				}
			}
			slices.Sort(want)
			require.Equal(t, want, matchAll(m, k), "step %d key %q", step, k)
		}
		for _, b := range m.exact {
			biggest = max(biggest, len(b.refs))
		}
		m.prefix.Walk(func(_ string, v interface{}) bool {
			biggest = max(biggest, len(v.(*bucket[int]).refs))
			return false
		})
	}
	require.Equal(t, len(active), m.Refs())
	require.Greater(t, biggest, posMapAt, "test never exercised the position index")
}

func BenchmarkMatcherMatch(b *testing.B) {
	for _, n := range []int{10_000, 1_000_000} {
		b.Run(fmt.Sprintf("patterns=%d", n), func(b *testing.B) {
			r := rand.New(rand.NewPCG(3, 4))
			m := NewMatcher[int]()
			users := n / 20
			key := func() string {
				return fmt.Sprintf("t%04d/u%07d/f%d", r.IntN(1000), r.IntN(users), r.IntN(10))
			}
			for i := range n {
				k := key()
				switch {
				case i%100 < 1:
					m.Add(Prefix(k[:6]), i)
				case i%100 < 30:
					m.Add(Prefix(k[:15]), i)
				default:
					m.Add(Exact(k), i)
				}
			}
			events := make([][]byte, 1<<14)
			for i := range events {
				events[i] = []byte(key())
			}
			hits := 0
			fn := func(int) { hits++ }
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				m.Match(events[i&(len(events)-1)], fn)
			}
			b.ReportMetric(float64(hits)/float64(b.N), "hits/op")
		})
	}
}
