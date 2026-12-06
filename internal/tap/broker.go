// Package tap provides a zero-overhead-when-idle, non-blocking live stream broker
// for inspecting normalized AI telemetry and per-subscriber routing decisions.
package tap

import (
	"sync"
	"sync/atomic"

	"github.com/lostproperty/othello/pkg/controlapi"
)

// Filter narrows live tap events for a specific client.
type Filter struct {
	Source     string
	EventType  string
	Signal     string
	Subscriber string
}

func (f Filter) Matches(ev controlapi.TapEvent) bool {
	if f.Source != "" && string(ev.Event.Source) != f.Source {
		return false
	}
	if f.EventType != "" && string(ev.Event.EventType) != f.EventType {
		return false
	}
	if f.Signal != "" && string(ev.Event.Signal) != f.Signal {
		return false
	}
	if f.Subscriber != "" {
		found := false
		for _, r := range ev.Routes {
			if r.Subscriber == f.Subscriber {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

type listener struct {
	ch     chan controlapi.TapEvent
	filter Filter
}

// Broker fans out sampled TapEvents to connected CLI or Web UI SSE listeners
// without ever blocking telemetry ingestion.
type Broker struct {
	active    atomic.Int32
	mu        sync.RWMutex
	nextID    uint64
	listeners map[uint64]*listener
}

// NewBroker creates a new live tap Broker.
func NewBroker() *Broker {
	return &Broker{
		listeners: make(map[uint64]*listener),
	}
}

// HasListeners returns true if at least one tap viewer is connected.
func (b *Broker) HasListeners() bool {
	return b != nil && b.active.Load() > 0
}

// Subscribe registers a new tap listener and returns its event channel plus an unsubscribe func.
func (b *Broker) Subscribe(f Filter, bufferSize int) (<-chan controlapi.TapEvent, func()) {
	if bufferSize <= 0 {
		bufferSize = 128
	}
	ch := make(chan controlapi.TapEvent, bufferSize)
	b.mu.Lock()
	b.nextID++
	id := b.nextID
	b.listeners[id] = &listener{ch: ch, filter: f}
	b.active.Add(1)
	b.mu.Unlock()

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			b.mu.Lock()
			if _, ok := b.listeners[id]; ok {
				delete(b.listeners, id)
				b.active.Add(-1)
				close(ch)
			}
			b.mu.Unlock()
		})
	}
	return ch, unsub
}

// Publish sends a TapEvent to all matching listeners without blocking.
// Slow listeners simply drop tap frames rather than stalling telemetry routing.
func (b *Broker) Publish(ev controlapi.TapEvent) {
	if !b.HasListeners() {
		return
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, l := range b.listeners {
		if !l.filter.Matches(ev) {
			continue
		}
		select {
		case l.ch <- ev:
		default:
		}
	}
}
