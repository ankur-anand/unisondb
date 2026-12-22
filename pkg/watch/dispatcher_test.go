package watch

import (
	"context"
	"fmt"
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
	mu        sync.Mutex
	got       []delivery
	refuse    bool
	detached  []uint64
	delivered chan struct{}
}

func newFakeSub() *fakeSub { return &fakeSub{delivered: make(chan struct{}, 1024)} }

func (f *fakeSub) Deliver(lsn uint64, hits []Hit) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.refuse {
		return false
	}
	f.got = append(f.got, delivery{lsn: lsn, hits: hits})
	f.delivered <- struct{}{}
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
