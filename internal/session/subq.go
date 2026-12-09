package session

import (
	"encoding/json"
	"sync"
	"time"
)

// subq is a bounded, never-blocking delivery queue for one subscriber. All
// methods that mutate it must be called with the owning session's lock held.
// On overflow the queued backlog is dropped and a marker (carrying the number
// of dropped items) is delivered as soon as there is room.
type subq[T any] struct {
	ch      chan T
	dropped uint64
	closed  bool
	marker  func(n uint64) T
	weight  func(T) uint64
}

func newSubq[T any](size int, marker func(uint64) T, weight func(T) uint64) *subq[T] {
	return &subq[T]{ch: make(chan T, size), marker: marker, weight: weight}
}

func (q *subq[T]) push(v T) {
	if q.closed {
		return
	}
	if q.dropped > 0 {
		select {
		case q.ch <- q.marker(q.dropped):
			q.dropped = 0
		default:
			q.dropped++
			return
		}
	}
	select {
	case q.ch <- v:
		return
	default:
	}
	// Overflow: drop the backlog (and this item).
	n := uint64(1)
	for drained := false; !drained; {
		select {
		case old := <-q.ch:
			n += q.weight(old)
		default:
			drained = true
		}
	}
	q.dropped = n
	select {
	case q.ch <- q.marker(n):
		q.dropped = 0
	default:
	}
}

func (q *subq[T]) close() {
	if !q.closed {
		q.closed = true
		close(q.ch)
	}
}

func streamMarker(n uint64) StreamItem { return StreamItem{Dropped: n} }
func streamWeight(it StreamItem) uint64 {
	if it.Dropped > 0 {
		return it.Dropped
	}
	return 1
}

func envWeight(e Envelope) uint64 {
	if e.Type == EvDropped {
		var d struct {
			Count uint64 `json:"count"`
		}
		if json.Unmarshal(e.Data, &d) == nil && d.Count > 0 {
			return d.Count
		}
	}
	return 1
}

func envMarker(session, transport string) func(uint64) Envelope {
	return func(n uint64) Envelope {
		d, _ := json.Marshal(map[string]uint64{"count": n})
		return Envelope{Seq: 0, TS: time.Now().UTC(), Session: session, Transport: transport,
			Origin: OriginDaemon, Type: EvDropped, Data: d}
	}
}

// evSub is an event subscriber.
type evSub struct {
	filter  EventFilter
	q       *subq[Envelope]
	closeCh chan struct{}
	once    sync.Once
}

func (e *evSub) match(env Envelope) bool {
	return (e.filter.Stream == "" || env.Stream == e.filter.Stream) &&
		(e.filter.Type == "" || env.Type == e.filter.Type)
}

// strSub is a byte-stream subscriber.
type strSub struct {
	q *subq[StreamItem]
}
