package positionstream

import (
	"errors"
	"math"
	"sync"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/model"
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
	afterID int64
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

func (h *Hub) Subscribe(tripID uuid.UUID, afterID int64) (*Subscription, error) {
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
	sub := &Subscription{hub: h, tripID: tripID, afterID: afterID, updates: make(chan trip.Position, h.buffer), done: make(chan struct{})}
	watchers[sub] = struct{}{}
	return sub, nil
}

func (h *Hub) Cursors() []model.PositionCursor {
	h.mu.Lock()
	defer h.mu.Unlock()
	cursors := make([]model.PositionCursor, 0, len(h.watchers))
	for tripID, watchers := range h.watchers {
		cursor := model.PositionCursor{TripID: tripID, AfterID: math.MaxInt64}
		for sub := range watchers {
			cursor.AfterID = min(cursor.AfterID, sub.afterID)
		}
		cursors = append(cursors, cursor)
	}
	return cursors
}

func (h *Hub) Publish(position trip.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.watchers[position.TripID] {
		if position.ID <= sub.afterID {
			continue
		}
		select {
		case sub.updates <- position:
			sub.afterID = position.ID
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
