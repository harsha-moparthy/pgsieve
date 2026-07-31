package engine

import (
	"context"
	"sync"
)

// Sub is one connected subscriber. The engine goroutine appends events to
// pending; the transport goroutine drains them with Next. Draining everything
// that has accumulated gives natural batching under load without adding
// latency when idle.
type Sub struct {
	ID   uint64
	User string

	mu      sync.Mutex
	pending []Event
	closed  bool
	notify  chan struct{}

	// shape tracks rows currently delivered to this subscriber:
	// table -> pk -> scope. Only the engine goroutine touches it.
	shape map[string]map[string]string
}

func newSub(id uint64, user string) *Sub {
	return &Sub{
		ID:     id,
		User:   user,
		notify: make(chan struct{}, 1),
		shape:  map[string]map[string]string{},
	}
}

// enqueue appends events for delivery. Engine goroutine only.
func (s *Sub) enqueue(evts ...Event) {
	if len(evts) == 0 {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.pending = append(s.pending, evts...)
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

// Next blocks until at least one event is available (or ctx is done / the sub
// is closed) and returns everything queued so far, in order.
func (s *Sub) Next(ctx context.Context) []Event {
	for {
		s.mu.Lock()
		if len(s.pending) > 0 {
			batch := s.pending
			s.pending = nil
			s.mu.Unlock()
			return batch
		}
		closed := s.closed
		s.mu.Unlock()
		if closed {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-s.notify:
		}
	}
}

func (s *Sub) close() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

// shapeAdd records that (table, pk) with the given scope has been delivered.
func (s *Sub) shapeAdd(table, pk, scope string) {
	m := s.shape[table]
	if m == nil {
		m = map[string]string{}
		s.shape[table] = m
	}
	m[pk] = scope
}

// shapeRemove forgets (table, pk); reports whether it was present.
func (s *Sub) shapeRemove(table, pk string) bool {
	m := s.shape[table]
	if m == nil {
		return false
	}
	_, ok := m[pk]
	delete(m, pk)
	return ok
}

// shapeKeysInScope lists delivered keys of table belonging to scope.
func (s *Sub) shapeKeysInScope(table, scope string) []string {
	var keys []string
	for pk, sc := range s.shape[table] {
		if sc == scope {
			keys = append(keys, pk)
		}
	}
	return keys
}
