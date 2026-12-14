package delivery

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/mty194911-cm/movgoo/internal/protocol"
)

const (
	adaptiveHeader      = "Movgoo-UDP-Adaptive"
	adaptiveTag    byte = 4
	maxFlight           = 64
	maxFlightBytes      = 512 << 10
	cleanRun            = 16
)

func OfferAdaptive(h http.Header) { h.Set(adaptiveHeader, "v2") }

func AdaptiveOffered(h http.Header) bool {
	v := h.Values(adaptiveHeader)
	return len(v) == 1 && v[0] == "v2"
}

func StartAdaptive(ctx context.Context, stream DuplexStream, submit func([]byte) error, limit int, abort func()) *Endpoint {
	return start(ctx, stream, submit, limit, abort, stream, adaptiveV2)
}

// Admission happens on application goroutines, feedback on the session loop.
// A reservation spans the input queue, first pass and every repair.
type flightController struct {
	mu                    sync.Mutex
	limit, count, bytes   int
	stride, clean, growth int
	cooldown              time.Time
}

func (f *flightController) reserve(size int) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.count >= f.limit || f.bytes+size > maxFlightBytes {
		return false
	}
	f.count++
	f.bytes += size
	if f.count == f.limit && f.growth == 0 {
		f.growth = f.limit
	}
	return true
}

func (f *flightController) release(size int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.count--
	f.bytes -= size
}

func (f *flightController) snapshot() (limit, bytes, stride int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limit, f.bytes, f.stride
}

// Do not amplify a local queue stall by increasing redundancy. Back off
// at most once per cooldown, even when many packets expire together.
func (f *flightController) pressure(now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.growth = 0
	if !now.Before(f.cooldown) {
		f.limit = max(4, f.limit/2)
		f.cooldown = now.Add(100 * time.Millisecond)
	}
}

func (f *flightController) feedback(gap bool, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if gap {
		f.clean, f.stride, f.growth = 0, 1, 0
		return
	}
	f.clean++
	if f.clean == cleanRun {
		f.clean = 0
		f.stride = min(3, f.stride+1)
	}
	if f.growth > 0 && !now.Before(f.cooldown) {
		f.growth--
		if f.growth == 0 {
			f.limit = min(maxFlight, f.limit+1)
		}
	}
}

// Spans use immutable 400-byte coordinates even if the path budget changes.
// Only their on-wire grouping changes. The largest UDP packet has 164 blocks.
type blockSpan struct{ first, end int }

func (p *outgoing) planWindows(stride int) {
	n := p.blocks()
	const maxBlocks = (protocol.MaxUDPPayload + 399) / 400
	var copies [maxBlocks]byte
	if p.round == 0 {
		for i := 0; i < n; i += stride {
			end := min(n, i+3)
			p.plan = append(p.plan, blockSpan{i, end})
			for j := i; j < end; j++ {
				copies[j]++
			}
			if end == n {
				break
			}
		}
	}
	// Fill only the uncovered edges. At full protection every block,
	// including a one-window packet, gets exactly three transmissions.
	var needed [maxBlocks]byte
	for i := 0; i < n; i++ {
		switch {
		case p.round > 0:
			if p.missing.has(i) {
				needed[i] = 1
			}
		case stride == 1:
			needed[i] = 3 - copies[i]
		case i == 0 || i == n-1:
			needed[i] = 2 - copies[i]
		}
	}
	for pass := 0; pass < 2; pass++ {
		for i := 0; i < n; {
			if needed[i] == 0 {
				i++
				continue
			}
			first := i
			for i < n && i-first < 3 && needed[i] > 0 {
				needed[i]--
				i++
			}
			p.plan = append(p.plan, blockSpan{first, i})
		}
	}
}

func (s *windowSession) budget() int {
	if wire, ok := s.stream.(interface{ MovgooDatagramBudget() int }); ok {
		return wire.MovgooDatagramBudget()
	}
	// Stock quic-go reports excessive sizes on submission instead.
	return protocol.MaxUDPPayload
}
