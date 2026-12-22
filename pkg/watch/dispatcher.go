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
)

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
	collect func(ref)
}

type ref struct {
	s  *subState
	id uint32
}

type subState struct {
	sub     Subscriber
	watches map[uint32]Pattern
	stamp   uint64 // seq of the batch hits belongs to
	hits    []Hit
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
	return call(ctx, d, func() (uint64, error) {
		s := d.subs[sub]
		if s == nil {
			s = &subState{sub: sub, watches: make(map[uint32]Pattern)}
			d.subs[sub] = s
		}
		if _, dup := s.watches[id]; dup {
			return 0, ErrDuplicateWatch
		}
		s.watches[id] = p
		d.matcher.Add(p, ref{s: s, id: id})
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
	d.touched = d.touched[:0]
	for i := range b.Events {
		d.cur = &b.Events[i]
		d.matcher.Match(d.cur.Key, d.collect)
	}
	d.cur = nil
	for _, s := range d.touched {
		hits := s.hits
		s.hits = nil
		if !s.sub.Deliver(b.LSN, hits) {
			d.remove(s)
			s.sub.Detached(b.LSN)
		}
	}
	clear(d.touched) // do not keep detached subscribers reachable
	d.lastLSN = b.LSN
	return nil
}

// addHit records that watch r matched the current event. A subscriber's hits
// for one event are contiguous, so a second watch on the same event joins
// the last hit instead of adding one.
func (d *Dispatcher) addHit(r ref) {
	s := r.s
	if s.stamp != d.seq {
		s.stamp = d.seq
		d.touched = append(d.touched, s)
	}
	if n := len(s.hits); n > 0 && s.hits[n-1].Event == d.cur {
		s.hits[n-1].WatchIDs = append(s.hits[n-1].WatchIDs, r.id)
		return
	}
	s.hits = append(s.hits, Hit{Event: d.cur, WatchIDs: []uint32{r.id}})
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
