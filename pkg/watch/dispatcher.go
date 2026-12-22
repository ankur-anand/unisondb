package watch

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
)

var (
	ErrClosed         = errors.New("watch: dispatcher is not running")
	ErrAlreadyRunning = errors.New("watch: dispatcher is already running")
	ErrDuplicateWatch = errors.New("watch: watch id already in use for this subscriber")
	ErrUnknownWatch   = errors.New("watch: no such watch")
	ErrOutOfOrder     = errors.New("watch: batch LSN is not after the last dispatched LSN")
	ErrTooManyWatches = errors.New("watch: too many watches in one call")
)

// MaxWatchMany is the most watches one WatchMany call may register. It bounds
// how long one call can hold up event delivery for the namespace.
const MaxWatchMany = 4096

// WatchSpec is one watch for WatchMany.
type WatchSpec struct {
	ID      uint32
	Pattern Pattern
}

// Hit is one event delivered to a subscriber, with the IDs of the
// subscriber's watches that matched it.
type Hit struct {
	Event    *Event
	WatchIDs []uint32
}

// Subscriber receives matches for its watches, typically one client
// connection. It is used as a map key, so it must be comparable: use a
// pointer type.
//
// Both methods are called on the dispatcher goroutine. They must not block
// and must not call back into the Dispatcher.
type Subscriber interface {
	// Deliver hands over every hit for the subscriber in one batch, in event
	// order. The hits slice and its contents now belong to the subscriber.
	// They share backing arrays with other subscribers' hits for the same
	// batch, capped so that appending reallocates instead of overwriting a
	// neighbour; holding them keeps that batch's hit arrays alive.
	//
	// Returning false means the subscriber cannot take the batch: it is
	// treated as not delivered, all the subscriber's watches are removed, and
	// Detached is called.
	Deliver(lsn uint64, hits []Hit) bool

	// Detached reports that the dispatcher removed the subscriber after a
	// refused Deliver. The subscriber has received every matching event with
	// an LSN below resumeLSN; to continue without a gap it must read from
	// resumeLSN, for example from the WAL.
	Detached(resumeLSN uint64)
}

// Dispatcher matches each Batch against the registered watches and delivers
// the hits, one Deliver per subscriber per batch.
//
// One goroutine (Run) owns all state. Watch, Unwatch and RemoveSubscriber
// run as commands on that goroutine between two batches, so every change
// takes effect at an exact LSN.
type Dispatcher struct {
	batches <-chan Batch
	cmds    chan func()
	done    chan struct{}
	running atomic.Bool

	// Owned by the Run goroutine.
	matcher *Matcher[ref]
	subs    map[Subscriber]*subState
	lastLSN uint64
	seq     uint64
	cur     *Event
	touched []*subState
	found   []found // every match of the current batch, in event order
	collect func(ref)
}

// found is one match recorded while a batch is being matched.
type found struct {
	s  *subState
	ev *Event
	id uint32
}

// maxKeptFound caps the matches buffer kept between batches, so one huge
// batch does not pin a huge buffer.
const maxKeptFound = 1 << 16

// maxArenaHits is the most hits (one changed key for one subscriber) a batch
// may have and still share one arena. A subscriber holding any of its hits
// keeps the whole arena alive, so this bounds what one queued batch can pin:
// about 36 bytes per hit, so 36 KB. Bigger batches give each subscriber its
// own slices, so a slow subscriber holds only its own hits.
const maxArenaHits = 1024

type ref struct {
	s  *subState
	id uint32
}

type subState struct {
	sub     Subscriber
	watches map[uint32]Pattern
	// Per-batch grouping state, valid while stamp equals the dispatcher seq.
	stamp  uint64
	lastEv *Event // event of the most recent match, to merge watch IDs
	nHits  int
	nIDs   int
	hits   []Hit    // this subscriber's slice of the batch hit arena
	ids    []uint32 // this subscriber's slice of the batch ID arena
}

// NewDispatcher returns a dispatcher that reads batches until the channel is
// closed. lastLSN is the LSN already processed: the first batch must have a
// higher one.
func NewDispatcher(lastLSN uint64, batches <-chan Batch) *Dispatcher {
	d := &Dispatcher{
		batches: batches,
		cmds:    make(chan func()),
		done:    make(chan struct{}),
		matcher: NewMatcher[ref](),
		subs:    make(map[Subscriber]*subState),
		lastLSN: lastLSN,
	}
	d.collect = d.addHit
	return d
}

// Run dispatches batches and applies commands until ctx is done or the batch
// channel is closed. It returns ErrOutOfOrder if a batch LSN does not
// increase. Run may be called only once.
func (d *Dispatcher) Run(ctx context.Context) error {
	if !d.running.CompareAndSwap(false, true) {
		return ErrAlreadyRunning
	}
	defer close(d.done)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case cmd := <-d.cmds:
			cmd()
		case b, ok := <-d.batches:
			if !ok {
				return nil
			}
			if err := d.dispatch(b); err != nil {
				return err
			}
		}
	}
}

// Watch registers watch id of sub on p. It returns the LSN the watch starts
// after: sub receives every matching event with a higher LSN.
func (d *Dispatcher) Watch(ctx context.Context, sub Subscriber, id uint32, p Pattern) (uint64, error) {
	return d.WatchMany(ctx, sub, []WatchSpec{{ID: id, Pattern: p}})
}

// WatchMany registers several watches of sub in one step: all of them start
// after the same returned LSN, or, on error, none is registered. It fails with
// ErrDuplicateWatch if an ID is already in use for sub or repeats in specs,
// and with ErrTooManyWatches if specs is longer than MaxWatchMany.
func (d *Dispatcher) WatchMany(ctx context.Context, sub Subscriber, specs []WatchSpec) (uint64, error) {
	if len(specs) > MaxWatchMany {
		return 0, fmt.Errorf("%w: %d, limit %d", ErrTooManyWatches, len(specs), MaxWatchMany)
	}
	return call(ctx, d, func() (uint64, error) {
		if len(specs) == 0 {
			return d.lastLSN, nil
		}
		s := d.subs[sub]
		created := s == nil
		if created {
			s = &subState{sub: sub, watches: make(map[uint32]Pattern, len(specs))}
		}
		for i, w := range specs {
			if _, dup := s.watches[w.ID]; dup {
				for _, undo := range specs[:i] {
					delete(s.watches, undo.ID)
				}
				return 0, fmt.Errorf("%w: %d", ErrDuplicateWatch, w.ID)
			}
			s.watches[w.ID] = w.Pattern
		}
		if created {
			d.subs[sub] = s
		}
		for _, w := range specs {
			d.matcher.Add(w.Pattern, ref{s: s, id: w.ID})
		}
		return d.lastLSN, nil
	})
}

// Unwatch removes watch id of sub. It returns the LSN of the last batch the
// watch could have matched.
func (d *Dispatcher) Unwatch(ctx context.Context, sub Subscriber, id uint32) (uint64, error) {
	return call(ctx, d, func() (uint64, error) {
		s := d.subs[sub]
		if s == nil {
			return 0, ErrUnknownWatch
		}
		p, ok := s.watches[id]
		if !ok {
			return 0, ErrUnknownWatch
		}
		delete(s.watches, id)
		d.matcher.Remove(p, ref{s: s, id: id})
		if len(s.watches) == 0 {
			delete(d.subs, sub)
		}
		return d.lastLSN, nil
	})
}

// RemoveSubscriber removes every watch of sub. Detached is not called.
func (d *Dispatcher) RemoveSubscriber(ctx context.Context, sub Subscriber) error {
	_, err := call(ctx, d, func() (struct{}, error) {
		if s := d.subs[sub]; s != nil {
			d.remove(s)
		}
		return struct{}{}, nil
	})
	return err
}

// Stats is a snapshot of the dispatcher's state.
type Stats struct {
	LastLSN     uint64
	Subscribers int
	Watches     int
	Patterns    int
}

// Stats returns a snapshot taken on the dispatcher goroutine.
func (d *Dispatcher) Stats(ctx context.Context) (Stats, error) {
	return call(ctx, d, func() (Stats, error) {
		return Stats{
			LastLSN:     d.lastLSN,
			Subscribers: len(d.subs),
			Watches:     d.matcher.Refs(),
			Patterns:    d.matcher.Patterns(),
		}, nil
	})
}

func (d *Dispatcher) dispatch(b Batch) error {
	if b.LSN <= d.lastLSN {
		return fmt.Errorf("%w: got %d after %d", ErrOutOfOrder, b.LSN, d.lastLSN)
	}
	d.seq++
	for i := range b.Events {
		d.cur = &b.Events[i]
		d.matcher.Match(d.cur.Key, d.collect)
	}
	d.cur = nil
	if len(d.touched) > 0 {
		d.group()
		d.deliver(b.LSN)
	}
	d.lastLSN = b.LSN
	return nil
}

// addHit records that watch r matched the current event, counting how much
// arena space its subscriber will need. A subscriber's matches for one event
// arrive together, so a repeat of lastEv is another watch ID on the same hit.
func (d *Dispatcher) addHit(r ref) {
	s := r.s
	if s.stamp != d.seq {
		s.stamp = d.seq
		s.lastEv, s.nHits, s.nIDs = nil, 0, 0
		d.touched = append(d.touched, s)
	}
	if s.lastEv != d.cur {
		s.lastEv = d.cur
		s.nHits++
	}
	s.nIDs++
	d.found = append(d.found, found{s: s, ev: d.cur, id: r.id})
}

// group builds every subscriber's hits for the batch. Up to maxArenaHits it
// uses two allocations: one arena of hits and one of watch IDs, carved into
// capped per-subscriber slices so a subscriber appending to its own slice
// cannot overwrite another's. Above that, each subscriber gets its own
// exactly sized slices.
func (d *Dispatcher) group() {
	var nHits int
	for _, s := range d.touched {
		nHits += s.nHits
	}
	if nHits > maxArenaHits {
		for _, s := range d.touched {
			s.hits = make([]Hit, 0, s.nHits)
			s.ids = make([]uint32, 0, s.nIDs)
		}
	} else {
		hits := make([]Hit, nHits)
		ids := make([]uint32, len(d.found))
		var h, i int
		for _, s := range d.touched {
			s.hits = hits[h : h : h+s.nHits]
			s.ids = ids[i : i : i+s.nIDs]
			h += s.nHits
			i += s.nIDs
		}
	}
	for _, f := range d.found {
		s := f.s
		s.ids = append(s.ids, f.id) // within capacity: no allocation
		n := len(s.ids)
		if last := len(s.hits) - 1; last >= 0 && s.hits[last].Event == f.ev {
			k := len(s.hits[last].WatchIDs) + 1
			s.hits[last].WatchIDs = s.ids[n-k : n : n]
			continue
		}
		s.hits = append(s.hits, Hit{Event: f.ev, WatchIDs: s.ids[n-1 : n : n]})
	}
	if cap(d.found) > maxKeptFound {
		d.found = nil
	} else {
		clear(d.found) // do not keep subscribers or events reachable
		d.found = d.found[:0]
	}
}

// deliver hands each touched subscriber its hits and detaches any that refuse.
func (d *Dispatcher) deliver(lsn uint64) {
	for _, s := range d.touched {
		hits := s.hits
		s.hits, s.ids, s.lastEv = nil, nil, nil
		if !s.sub.Deliver(lsn, hits) {
			d.remove(s)
			s.sub.Detached(lsn)
		}
	}
	clear(d.touched) // do not keep detached subscribers reachable
	d.touched = d.touched[:0]
}

func (d *Dispatcher) remove(s *subState) {
	for id, p := range s.watches {
		d.matcher.Remove(p, ref{s: s, id: id})
	}
	delete(d.subs, s.sub)
}

// call runs fn on the dispatcher goroutine and waits for its result. Once fn
// has been handed over it always runs, so the caller waits for the result
// even if ctx is done: a command never half-happens.
func call[T any](ctx context.Context, d *Dispatcher, fn func() (T, error)) (T, error) {
	type result struct {
		v   T
		err error
	}
	reply := make(chan result, 1)
	op := func() {
		v, err := fn()
		reply <- result{v, err}
	}
	var zero T
	select {
	case d.cmds <- op:
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-d.done:
		return zero, ErrClosed
	}
	r := <-reply
	return r.v, r.err
}
