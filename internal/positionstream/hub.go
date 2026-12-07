package positionstream

import (
	"errors"
	"sync"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
)

var (
	ErrClosed         = errors.New("position subscriptions are shutting down")
	ErrSlowSubscriber = errors.New("subscriber position buffer is full")
)

type Hub struct {
	mu       sync.Mutex
	buffer   int
	stopped  chan struct{}
	watchers map[uuid.UUID]map[*Subscription]struct{}
}

func New(buffer int) *Hub {
	return &Hub{buffer: buffer, stopped: make(chan struct{}), watchers: make(map[uuid.UUID]map[*Subscription]struct{})}
}

type Subscription struct {
	hub     *Hub
	tripID  uuid.UUID
	updates chan trip.Position
	done    chan struct{}
	err     error
}

func (s *Subscription) Updates() <-chan trip.Position { return s.updates }
func (s *Subscription) Done() <-chan struct{}         { return s.done }

func (s *Subscription) Err() error {
	select {
	case <-s.done:
		return s.err
	default:
		return nil
	}
}

func (s *Subscription) Close() {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	s.hub.remove(s, nil)
}

func (h *Hub) Done() <-chan struct{} { return h.stopped }

func (h *Hub) Subscribe(tripID uuid.UUID) (*Subscription, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.stopped:
		return nil, ErrClosed
	default:
	}
	watchers := h.watchers[tripID]
	if watchers == nil {
		watchers = make(map[*Subscription]struct{})
		h.watchers[tripID] = watchers
	}
	sub := &Subscription{hub: h, tripID: tripID, updates: make(chan trip.Position, h.buffer), done: make(chan struct{})}
	watchers[sub] = struct{}{}
	return sub, nil
}

func (h *Hub) Publish(position trip.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.watchers[position.TripID] {
		select {
		case sub.updates <- position:
		default:
			h.remove(sub, ErrSlowSubscriber)
		}
	}
}

func (h *Hub) Finish(tripID uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.watchers[tripID] {
		h.remove(sub, nil)
	}
}

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.stopped:
		return
	default:
		close(h.stopped)
	}
	for _, watchers := range h.watchers {
		for sub := range watchers {
			h.remove(sub, ErrClosed)
		}
	}
}

func (h *Hub) remove(sub *Subscription, err error) {
	watchers := h.watchers[sub.tripID]
	if _, ok := watchers[sub]; !ok {
		return
	}
	delete(watchers, sub)
	if len(watchers) == 0 {
		delete(h.watchers, sub.tripID)
	}
	sub.err = err
	close(sub.done)
	close(sub.updates)
}
