package transform

import (
	"hash/fnv"
	"math"
	"sync/atomic"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/controlapi"
)

// Sampler performs deterministic per-subscriber sampling keyed by TraceID or SessionID
// so multi-step agent traces and sessions stay coherent when sampled.
type Sampler struct {
	rate      float64
	threshold uint64
	salt      string
	seq       atomic.Uint64
}

// NewSampler creates a Sampler from config (nil config keeps 100%).
func NewSampler(salt string, cfg *config.SampleConfig) *Sampler {
	if cfg == nil || cfg.Rate >= 1.0 {
		return &Sampler{rate: 1.0, threshold: math.MaxUint64, salt: salt}
	}
	if cfg.Rate <= 0 {
		return &Sampler{rate: 0.0, threshold: 0, salt: salt}
	}
	return &Sampler{
		rate:      cfg.Rate,
		threshold: uint64(cfg.Rate * float64(math.MaxUint64)),
		salt:      salt,
	}
}

// Allow returns true if ev should be kept for this subscriber.
func (s *Sampler) Allow(ev *controlapi.AIEvent) bool {
	if s == nil || s.rate >= 1.0 {
		return true
	}
	if s.rate <= 0.0 {
		return false
	}

	key := ""
	if ev != nil {
		if ev.TraceID != "" {
			key = ev.TraceID
		} else if ev.SessionID != "" {
			key = ev.SessionID
		}
	}

	h := fnv.New64a()
	_, _ = h.Write([]byte(s.salt))
	_, _ = h.Write([]byte{0})
	if key != "" {
		_, _ = h.Write([]byte(key))
	} else {
		n := s.seq.Add(1)
		var b [8]byte
		for i := 0; i < 8; i++ {
			b[i] = byte(n >> (i * 8))
		}
		_, _ = h.Write(b[:])
	}
	return h.Sum64() <= s.threshold
}
