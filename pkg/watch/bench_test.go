package watch

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"testing"
	"time"
)

// Workload: keys "t0042/u0001234/f3" (tenant/user/field). Watches are 1%
// tenant prefixes, 29% user prefixes and 70% exact keys. Half the events land
// on a watched key, half are random keys.

const (
	benchTenants = 1000
	benchFields  = 10
)

func benchKey(t, u, f int) []byte { return fmt.Appendf(nil, "t%04d/u%07d/f%d", t, u, f) }

type benchWatch struct {
	p       Pattern
	t, u, f int
}

func benchWatches(n int) []benchWatch {
	r := rand.New(rand.NewPCG(7, 1))
	users := max(100, n/20)
	out := make([]benchWatch, n)
	for i := range out {
		t, u, f := r.IntN(benchTenants), r.IntN(users), r.IntN(benchFields)
		k := string(benchKey(t, u, f))
		switch p := r.IntN(100); {
		case p < 1:
			out[i] = benchWatch{Prefix(k[:6]), t, u, f}
		case p < 30:
			out[i] = benchWatch{Prefix(k[:15]), t, u, f}
		default:
			out[i] = benchWatch{Exact(k), t, u, f}
		}
	}
	return out
}

func benchEvents(ws []benchWatch, count int) [][]byte {
	r := rand.New(rand.NewPCG(9, 2))
	users := max(100, len(ws)/20)
	out := make([][]byte, count)
	for i := range out {
		if i%2 == 0 {
			w := ws[r.IntN(len(ws))]
			out[i] = benchKey(w.t, w.u, w.f)
		} else {
			out[i] = benchKey(r.IntN(benchTenants), r.IntN(users), r.IntN(benchFields))
		}
	}
	return out
}

// nopSub accepts everything and keeps nothing, so the benchmark measures the
// dispatcher, not a queue.
type nopSub struct{ hits int }

func (s *nopSub) Deliver(_ uint64, hits []Hit) bool { s.hits += len(hits); return true }
func (s *nopSub) Detached(uint64)                   {}

type benchDispatcher struct {
	d          *Dispatcher
	batches    chan Batch
	subs       []*nopSub
	events     [][]byte
	lsn        uint64
	bytesWatch float64
	nsWatch    float64
}

var (
	benchMu    sync.Mutex
	benchCache = map[int]*benchDispatcher{}
)

// dispatcherWith returns a running dispatcher holding n watches spread over
// n/1000 subscribers (1,000 watches per connection). Built once per n.
func dispatcherWith(b *testing.B, n int) *benchDispatcher {
	benchMu.Lock()
	defer benchMu.Unlock()
	if bd, ok := benchCache[n]; ok {
		return bd
	}
	ws := benchWatches(n)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	bd := &benchDispatcher{batches: make(chan Batch, 1024), events: benchEvents(ws, 1<<14)}
	bd.d = NewDispatcher(0, bd.batches)
	go func() { _ = bd.d.Run(context.Background()) }()
	bd.subs = make([]*nopSub, max(1, n/1000))
	for i := range bd.subs {
		bd.subs[i] = &nopSub{}
	}
	ctx := context.Background()
	start := time.Now()
	for i, w := range ws {
		if _, err := bd.d.Watch(ctx, bd.subs[i%len(bd.subs)], uint32(i), w.p); err != nil {
			b.Fatal(err)
		}
	}
	bd.nsWatch = float64(time.Since(start).Nanoseconds()) / float64(n)

	runtime.GC()
	runtime.ReadMemStats(&after)
	bd.bytesWatch = float64(after.HeapAlloc-before.HeapAlloc) / float64(n)
	benchCache[n] = bd
	return bd
}

// BenchmarkDispatch: one op is one batch through Run (match, group per
// subscriber, Deliver), including the channel send that feeds it.
func BenchmarkDispatch(b *testing.B) {
	for _, n := range []int{10_000, 1_000_000} {
		for _, perBatch := range []int{1, 10} {
			b.Run(fmt.Sprintf("watches=%d/events=%d", n, perBatch), func(b *testing.B) {
				bd := dispatcherWith(b, n)
				batches := make([]Batch, 1024)
				for i := range batches {
					evs := make([]Event, perBatch)
					for j := range evs {
						evs[j] = Event{Key: bd.events[(i*perBatch+j)&(len(bd.events)-1)]}
					}
					batches[i] = Batch{Events: evs}
				}
				hitsBefore := totalHits(b, bd)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					bd.lsn++
					bt := batches[i&(len(batches)-1)]
					bt.LSN = bd.lsn
					bd.batches <- bt
				}
				hits := totalHits(b, bd) - hitsBefore // also waits for Run to finish
				b.StopTimer()
				b.ReportMetric(float64(hits)/float64(b.N), "hits/batch")
				b.ReportMetric(bd.bytesWatch, "heap-B/watch")
				b.ReportMetric(bd.nsWatch, "ns/Watch-call")
			})
		}
	}
}

// totalHits reads the subscribers' counters on the dispatcher goroutine, after
// every batch sent so far has been dispatched.
func totalHits(b *testing.B, bd *benchDispatcher) int {
	var total int
	_, err := call(context.Background(), bd.d, func() (struct{}, error) {
		for _, s := range bd.subs {
			total += s.hits
		}
		return struct{}{}, nil
	})
	if err != nil {
		b.Fatal(err)
	}
	return total
}

// BenchmarkWatchUnwatch: one op is a Watch plus an Unwatch, each a round trip
// to the dispatcher goroutine, on a dispatcher already holding n watches.
func BenchmarkWatchUnwatch(b *testing.B) {
	for _, n := range []int{10_000, 1_000_000} {
		b.Run(fmt.Sprintf("watches=%d", n), func(b *testing.B) {
			bd := dispatcherWith(b, n)
			sub := &nopSub{}
			ctx := context.Background()
			r := rand.New(rand.NewPCG(5, 6))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				p := Exact(string(benchKey(r.IntN(benchTenants), r.IntN(n/20), r.IntN(benchFields))))
				if _, err := bd.d.Watch(ctx, sub, 1, p); err != nil {
					b.Fatal(err)
				}
				if _, err := bd.d.Unwatch(ctx, sub, 1); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkMatcherMemory: heap per registration for the bare matcher, with
// no dispatcher bookkeeping. One op builds a matcher of n patterns.
func BenchmarkMatcherMemory(b *testing.B) {
	for _, n := range []int{10_000, 1_000_000} {
		b.Run(fmt.Sprintf("patterns=%d", n), func(b *testing.B) {
			ws := benchWatches(n)
			var perPattern float64
			for i := 0; i < b.N; i++ {
				runtime.GC()
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				m := NewMatcher[uint32]()
				for j, w := range ws {
					m.Add(w.p, uint32(j))
				}
				runtime.GC()
				runtime.ReadMemStats(&after)
				perPattern = float64(after.HeapAlloc-before.HeapAlloc) / float64(n)
				runtime.KeepAlive(m)
			}
			b.ReportMetric(perPattern, "heap-B/watch")
		})
	}
}
