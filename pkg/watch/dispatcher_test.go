package watch

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type delivery struct {
	lsn  uint64
	hits []Hit
}

type fakeSub struct {
	mu       sync.Mutex
	got      []delivery
	refuse   bool
	detached []uint64
}

func newFakeSub() *fakeSub { return &fakeSub{} }

func (f *fakeSub) Deliver(lsn uint64, hits []Hit) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.refuse {
		return false
	}
	f.got = append(f.got, delivery{lsn: lsn, hits: hits})
	return true
}

func (f *fakeSub) Detached(resumeLSN uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.detached = append(f.detached, resumeLSN)
}

func (f *fakeSub) deliveries() []delivery {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]delivery(nil), f.got...)
}

// keysOf flattens deliveries to "lsn:key[ids]" for readable assertions.
func keysOf(ds []delivery) []string {
	var out []string
	for _, d := range ds {
		for _, h := range d.hits {
			out = append(out, fmt.Sprintf("%d:%s%v", d.lsn, h.Event.Key, h.WatchIDs))
		}
	}
	return out
}

type harness struct {
	d       *Dispatcher
	batches chan Batch
	errc    chan error
	cancel  context.CancelFunc
}

func start(t *testing.T, lastLSN uint64) *harness {
	t.Helper()
	batches := make(chan Batch)
	ctx, cancel := context.WithCancel(context.Background())
	h := &harness{d: NewDispatcher(lastLSN, batches), batches: batches, errc: make(chan error, 1), cancel: cancel}
	go func() { h.errc <- h.d.Run(ctx) }()
	t.Cleanup(cancel)
	return h
}

func kv(lsn uint64, keys ...string) Batch {
	b := Batch{LSN: lsn}
	for _, k := range keys {
		b.Events = append(b.Events, Event{LSN: lsn, Key: []byte(k)})
	}
	return b
}

// sync waits until every batch sent so far has been dispatched: a command
// runs only after the batch before it is finished.
func (h *harness) sync(t *testing.T) Stats {
	t.Helper()
	s, err := h.d.Stats(context.Background())
	require.NoError(t, err)
	return s
}

func TestWatchStartsAfterReturnedLSN(t *testing.T) {
	h := start(t, 10)
	sub := newFakeSub()
	ctx := context.Background()

	h.batches <- kv(11, "a")
	lsn, err := h.d.Watch(ctx, sub, 1, Exact("a"))
	require.NoError(t, err)
	require.Equal(t, uint64(11), lsn, "the watch starts after the batch already dispatched")

	h.batches <- kv(12, "a")
	h.sync(t)
	assert.Equal(t, []string{"12:a[1]"}, keysOf(sub.deliveries()))
}

func TestOneDeliverPerSubscriberPerBatch(t *testing.T) {
	h := start(t, 0)
	a, b := newFakeSub(), newFakeSub()
	ctx := context.Background()
	for _, w := range []struct {
		s  *fakeSub
		id uint32
		p  Pattern
	}{
		{a, 7, Prefix("orders/")},
		{a, 42, Exact("orders/123")},
		{b, 3, Exact("orders/123")},
		{b, 4, Prefix("users/")},
	} {
		_, err := h.d.Watch(ctx, w.s, w.id, w.p)
		require.NoError(t, err)
	}

	// One transaction touching three keys.
	h.batches <- kv(1, "orders/123", "users/9", "orders/5")
	h.sync(t)

	da := a.deliveries()
	require.Len(t, da, 1, "one Deliver for the whole batch")
	assert.ElementsMatch(t, []uint32{42, 7}, da[0].hits[0].WatchIDs, "both of A's watches on one hit")
	assert.Equal(t, []string{"1:orders/123[42 7]", "1:orders/5[7]"}, keysOf(da), "hits in event order")

	assert.Equal(t, []string{"1:orders/123[3]", "1:users/9[4]"}, keysOf(b.deliveries()))
}

func TestNoMatchNoDeliver(t *testing.T) {
	h := start(t, 0)
	sub := newFakeSub()
	_, err := h.d.Watch(context.Background(), sub, 1, Prefix("x/"))
	require.NoError(t, err)

	h.batches <- kv(1, "y/1")
	assert.Equal(t, uint64(1), h.sync(t).LastLSN)
	assert.Empty(t, sub.deliveries())
}

func TestRefusedDeliverDetaches(t *testing.T) {
	h := start(t, 0)
	sub := newFakeSub()
	ctx := context.Background()
	_, err := h.d.Watch(ctx, sub, 1, Prefix(""))
	require.NoError(t, err)

	h.batches <- kv(1, "k")
	h.sync(t)
	sub.mu.Lock()
	sub.refuse = true
	sub.mu.Unlock()

	h.batches <- kv(2, "k")
	st := h.sync(t)
	assert.Equal(t, 0, st.Subscribers)
	assert.Equal(t, 0, st.Watches)
	sub.mu.Lock()
	assert.Equal(t, []uint64{2}, sub.detached, "resume from the refused batch")
	sub.refuse = false
	sub.mu.Unlock()

	h.batches <- kv(3, "k")
	h.sync(t)
	assert.Equal(t, []string{"1:k[1]"}, keysOf(sub.deliveries()), "nothing after detach")

	// The same subscriber can watch again.
	lsn, err := h.d.Watch(ctx, sub, 1, Prefix(""))
	require.NoError(t, err)
	assert.Equal(t, uint64(3), lsn)
}

func TestUnwatchAndRemoveSubscriber(t *testing.T) {
	h := start(t, 0)
	sub := newFakeSub()
	ctx := context.Background()
	_, err := h.d.Watch(ctx, sub, 1, Exact("a"))
	require.NoError(t, err)
	_, err = h.d.Watch(ctx, sub, 2, Exact("b"))
	require.NoError(t, err)

	_, err = h.d.Watch(ctx, sub, 1, Exact("z"))
	require.ErrorIs(t, err, ErrDuplicateWatch)
	_, err = h.d.Unwatch(ctx, sub, 99)
	require.ErrorIs(t, err, ErrUnknownWatch)
	_, err = h.d.Unwatch(ctx, newFakeSub(), 1)
	require.ErrorIs(t, err, ErrUnknownWatch)

	_, err = h.d.Unwatch(ctx, sub, 1)
	require.NoError(t, err)
	h.batches <- kv(1, "a", "b")
	h.sync(t)
	assert.Equal(t, []string{"1:b[2]"}, keysOf(sub.deliveries()))

	require.NoError(t, h.d.RemoveSubscriber(ctx, sub))
	h.batches <- kv(2, "a", "b")
	st := h.sync(t)
	assert.Equal(t, []string{"1:b[2]"}, keysOf(sub.deliveries()))
	assert.Equal(t, Stats{LastLSN: 2}, st)
	sub.mu.Lock()
	assert.Empty(t, sub.detached, "RemoveSubscriber does not call Detached")
	sub.mu.Unlock()
}

func TestOutOfOrderBatchStopsRun(t *testing.T) {
	h := start(t, 5)
	h.batches <- kv(5, "a")
	require.ErrorIs(t, <-h.errc, ErrOutOfOrder)
}

func TestCommandsAfterStop(t *testing.T) {
	h := start(t, 0)
	close(h.batches)
	require.NoError(t, <-h.errc)

	_, err := h.d.Watch(context.Background(), newFakeSub(), 1, Exact("a"))
	require.ErrorIs(t, err, ErrClosed)
	require.ErrorIs(t, h.d.Run(context.Background()), ErrAlreadyRunning)
}

func TestCommandHonoursContextBeforeRun(t *testing.T) {
	d := NewDispatcher(0, make(chan Batch))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := d.Watch(ctx, newFakeSub(), 1, Exact("a"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// Watches come and go from many goroutines while batches flow. Every
// delivery must be for a key the subscriber watched, with increasing LSNs.
// Run with -race.
func TestConcurrentWatchersAndBatches(t *testing.T) {
	h := start(t, 0)
	ctx := context.Background()
	subs := make([]*fakeSub, 8)
	for i := range subs {
		subs[i] = newFakeSub()
	}

	var wg sync.WaitGroup
	for i, s := range subs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 200 {
				p := Exact(fmt.Sprintf("k%d", j%10))
				if i%2 == 1 {
					p = Prefix(fmt.Sprintf("k%d", j%3))
				}
				_, err := h.d.Watch(ctx, s, uint32(j), p)
				assert.NoError(t, err)
				if j%3 == 0 {
					_, err = h.d.Unwatch(ctx, s, uint32(j))
					assert.NoError(t, err)
				}
			}
		}()
	}
	for lsn := uint64(1); lsn <= 500; lsn++ {
		h.batches <- kv(lsn, fmt.Sprintf("k%d", lsn%10), fmt.Sprintf("k%d", (lsn+3)%10))
	}
	wg.Wait()
	h.sync(t)

	for _, s := range subs {
		var last uint64
		for _, d := range s.deliveries() {
			require.Greater(t, d.lsn, last)
			last = d.lsn
			require.NotEmpty(t, d.hits)
		}
	}
}

func TestWatchManyIsAllOrNothing(t *testing.T) {
	h := start(t, 5)
	sub := newFakeSub()
	ctx := context.Background()

	lsn, err := h.d.WatchMany(ctx, sub, []WatchSpec{{1, Exact("a")}, {2, Prefix("b/")}, {3, Exact("c")}})
	require.NoError(t, err)
	assert.Equal(t, uint64(5), lsn, "all watches start after one LSN")

	_, err = h.d.WatchMany(ctx, sub, []WatchSpec{{4, Exact("d")}, {2, Exact("e")}})
	require.ErrorIs(t, err, ErrDuplicateWatch, "ID already in use")
	_, err = h.d.WatchMany(ctx, sub, []WatchSpec{{5, Exact("f")}, {5, Exact("g")}})
	require.ErrorIs(t, err, ErrDuplicateWatch, "ID repeated in the call")
	other := newFakeSub()
	_, err = h.d.WatchMany(ctx, other, []WatchSpec{{1, Exact("h")}, {1, Exact("h")}})
	require.ErrorIs(t, err, ErrDuplicateWatch)

	st := h.sync(t)
	assert.Equal(t, 3, st.Watches, "failed calls registered nothing")
	assert.Equal(t, 1, st.Subscribers, "failed call left no empty subscriber behind")

	// IDs from failed calls are still free.
	_, err = h.d.WatchMany(ctx, sub, []WatchSpec{{4, Exact("d")}, {5, Exact("f")}})
	require.NoError(t, err)

	_, err = h.d.WatchMany(ctx, sub, make([]WatchSpec, MaxWatchMany+1))
	require.ErrorIs(t, err, ErrTooManyWatches)

	lsn, err = h.d.WatchMany(ctx, other, nil)
	require.NoError(t, err)
	assert.Equal(t, uint64(5), lsn)
	assert.Equal(t, 1, h.sync(t).Subscribers, "an empty call adds no subscriber")

	h.batches <- kv(6, "a", "b/x", "d", "h")
	h.sync(t)
	assert.Equal(t, []string{"6:a[1]", "6:b/x[2]", "6:d[4]"}, keysOf(sub.deliveries()))
	assert.Empty(t, other.deliveries())
}

// greedySub appends to the hits it is given, as a careless subscriber might.
type greedySub struct{ got [][]Hit }

func (g *greedySub) Deliver(_ uint64, hits []Hit) bool {
	hits[0].WatchIDs = append(hits[0].WatchIDs, 999)
	hits = append(hits, Hit{WatchIDs: []uint32{999}})
	g.got = append(g.got, hits)
	return true
}
func (g *greedySub) Detached(uint64) {}

func TestSubscriberCannotOverwriteAnother(t *testing.T) {
	h := start(t, 0)
	ctx := context.Background()
	a, b, c := &greedySub{}, &greedySub{}, &greedySub{}
	for _, s := range []*greedySub{a, b, c} {
		_, err := h.d.WatchMany(ctx, s, []WatchSpec{{1, Prefix("k")}, {2, Exact("k1")}})
		require.NoError(t, err)
	}
	h.batches <- kv(1, "k1", "k2")
	h.sync(t)
	for name, s := range map[string]*greedySub{"a": a, "b": b, "c": c} {
		require.Len(t, s.got, 1, name)
		hits := s.got[0]
		require.Len(t, hits, 3, name)
		assert.ElementsMatch(t, []uint32{1, 2, 999}, hits[0].WatchIDs, name)
		assert.Equal(t, "k2", string(hits[1].Event.Key), name)
		assert.Equal(t, []uint32{1}, hits[1].WatchIDs, name)
	}
}

// TestDispatchMatchesBruteForce runs random watches, unwatches, removals,
// refusals and batches, and checks every delivery against a model that
// tests every watch against every event.
func TestDispatchMatchesBruteForce(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 3))
	keys := []string{"a", "a/1", "a/2", "a/2/x", "b", "b/1", "b/2/y", "c"}
	randPattern := func() Pattern {
		k := keys[r.IntN(len(keys))]
		if r.IntN(2) == 0 {
			return Exact(k)
		}
		return Prefix(k[:r.IntN(len(k)+1)])
	}

	h := start(t, 0)
	ctx := context.Background()
	subs := make([]*fakeSub, 6)
	model := make([]map[uint32]Pattern, len(subs))
	nextID := make([]uint32, len(subs))
	want := make([][]string, len(subs))
	for i := range subs {
		subs[i] = newFakeSub()
		model[i] = map[uint32]Pattern{}
	}
	var lsn uint64

	for step := 0; step < 3000; step++ {
		i := r.IntN(len(subs))
		switch op := r.IntN(10); {
		case op < 3:
			var specs []WatchSpec
			for n := 1 + r.IntN(4); n > 0; n-- {
				nextID[i]++
				specs = append(specs, WatchSpec{nextID[i], randPattern()})
			}
			if r.IntN(10) == 0 { // a bad call must change nothing
				specs = append(specs, specs[0])
				_, err := h.d.WatchMany(ctx, subs[i], specs)
				require.ErrorIs(t, err, ErrDuplicateWatch)
				break
			}
			_, err := h.d.WatchMany(ctx, subs[i], specs)
			require.NoError(t, err)
			for _, w := range specs {
				model[i][w.ID] = w.Pattern
			}
		case op < 4:
			for id := range model[i] {
				_, err := h.d.Unwatch(ctx, subs[i], id)
				require.NoError(t, err)
				delete(model[i], id)
				break
			}
		case op < 5 && r.IntN(4) == 0:
			require.NoError(t, h.d.RemoveSubscriber(ctx, subs[i]))
			clear(model[i])
		default:
			lsn++
			var ks []string
			for n := 1 + r.IntN(5); n > 0; n-- {
				ks = append(ks, keys[r.IntN(len(keys))])
			}
			refuser := -1
			if r.IntN(20) == 0 {
				refuser = i
				subs[i].mu.Lock()
				subs[i].refuse = true
				subs[i].mu.Unlock()
			}
			h.batches <- kv(lsn, ks...)
			h.sync(t)
			for j := range subs {
				var got []string
				for _, k := range ks {
					var ids []uint32
					for id, p := range model[j] {
						if p.Matches([]byte(k)) {
							ids = append(ids, id)
						}
					}
					if len(ids) > 0 {
						slices.Sort(ids)
						got = append(got, fmt.Sprintf("%d:%s%v", lsn, k, ids))
					}
				}
				if len(got) == 0 {
					continue
				}
				if j == refuser {
					clear(model[j]) // refused: detached, watches gone
					continue
				}
				want[j] = append(want[j], got...)
			}
			if refuser >= 0 {
				subs[refuser].mu.Lock()
				subs[refuser].refuse = false
				subs[refuser].mu.Unlock()
			}
		}
	}
	for j, s := range subs {
		var got []string
		for _, d := range s.deliveries() {
			for _, hit := range d.hits {
				ids := slices.Clone(hit.WatchIDs)
				slices.Sort(ids)
				got = append(got, fmt.Sprintf("%d:%s%v", d.lsn, hit.Event.Key, ids))
			}
		}
		assert.Equal(t, want[j], got, "subscriber %d", j)
	}
}

// collectSub keeps the last hits slice it was given.
type collectSub struct{ hits []Hit }

func (c *collectSub) Deliver(_ uint64, hits []Hit) bool { c.hits = hits; return true }
func (c *collectSub) Detached(uint64)                   {}

// TestBigBatchesDoNotShareAnArena drives dispatch directly to count its
// allocations: a small batch shares one arena (2 allocations), a big one gives
// each subscriber its own slices (2 per subscriber).
func TestBigBatchesDoNotShareAnArena(t *testing.T) {
	for _, tc := range []struct {
		name   string
		subs   int
		allocs float64
	}{
		{"small batch shares one arena", maxArenaHits / 2, 2},
		{"big batch gives each subscriber its own slices", maxArenaHits/2 + 1, 2 * float64(maxArenaHits/2+1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := NewDispatcher(0, nil)
			subs := make([]*collectSub, tc.subs)
			for i := range subs {
				subs[i] = &collectSub{}
				s := &subState{sub: subs[i], watches: map[uint32]Pattern{1: Prefix("k"), 2: Exact("k1")}}
				d.subs[subs[i]] = s
				d.matcher.Add(Prefix("k"), ref{s, 1})
				d.matcher.Add(Exact("k1"), ref{s, 2})
			}
			b := kv(1, "k1", "k2") // 2 hits per subscriber
			require.NoError(t, d.dispatch(b))
			allocs := testing.AllocsPerRun(20, func() {
				b.LSN++
				_ = d.dispatch(b)
			})
			assert.Equal(t, tc.allocs, allocs)

			for _, s := range subs {
				require.Len(t, s.hits, 2)
				assert.Equal(t, 2, cap(s.hits), "capped to its own hits")
				assert.Equal(t, "k1", string(s.hits[0].Event.Key))
				assert.ElementsMatch(t, []uint32{1, 2}, s.hits[0].WatchIDs)
				assert.Equal(t, "k2", string(s.hits[1].Event.Key))
				assert.Equal(t, []uint32{1}, s.hits[1].WatchIDs)
			}
		})
	}
}
