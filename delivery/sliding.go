package delivery

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go/quicvarint"
	"github.com/mty194911-cm/movgoo/internal/protocol"
)

const (
	flightLimit    = 4
	reorderGrace   = 20 * time.Millisecond
	windowLifetime = 5 * time.Second
)

// Each HTTP/3 association has its own ID space. Only run mutates send and
// reassembly state. Stream I/O is independent so a delayed ACK cannot block
// the DATAGRAM reader or the small-packet scheduler.
type windowSession struct {
	*Endpoint
	slots            chan struct{}
	parts            chan windowPart
	streamParts      chan windowPart
	streamBytes      atomic.Int64
	controls         chan feedback
	writes           chan []byte
	flight           *flightController
	rxBytes          int
	tx               map[uint64]*outgoing
	rx               map[uint64]*incoming
	nextID, latestID uint64
	completed        [historySize]uint64
	retryAt          time.Time
}

func StartSliding(ctx context.Context, stream DuplexStream, submit func([]byte) error, limit int, abort func()) *Endpoint {
	return start(ctx, stream, submit, limit, abort, stream, slidingV1)
}

func (e *Endpoint) startSliding(w io.Writer, adaptive bool) {
	capacity := flightLimit
	if adaptive {
		capacity = maxFlight
	}
	s := &windowSession{
		Endpoint: e, parts: make(chan windowPart, 32),
		controls: make(chan feedback, 2*capacity), writes: make(chan []byte, 4*capacity),
		tx: make(map[uint64]*outgoing), rx: make(map[uint64]*incoming),
	}
	if adaptive {
		s.flight = &flightController{limit: 8, stride: 1}
		s.streamParts = make(chan windowPart, maxFlight+pendingPackets)
	} else {
		s.slots = make(chan struct{}, flightLimit)
	}
	e.slide = s
	e.large = make(chan []byte, capacity)
	e.received = make(chan []byte, flightLimit)
	e.workers.Go(func() { e.cancel(s.readControls()) })
	e.workers.Go(func() { e.cancel(s.writeControls(w)) })
	e.workers.Go(func() {
		for e.enqueueReceived(e.readDatagram(e.ctx)) {
		}
	})
	e.workers.Go(func() { e.cancel(s.run()) })
}

func (s *windowSession) readControls() error {
	if s.flight != nil {
		return s.readAdaptive()
	}
	var b controlFrame
	for {
		if _, err := io.ReadFull(s.stream, b[:]); err != nil {
			return err
		}
		m, ok := b.decode(s.limit)
		if !ok {
			return errors.New("invalid UDP window feedback")
		}
		select {
		case s.controls <- m:
		case <-s.ctx.Done():
			return context.Cause(s.ctx)
		}
	}
}

func (s *windowSession) writeControls(w io.Writer) error {
	for {
		select {
		case <-s.ctx.Done():
			return context.Cause(s.ctx)
		case b := <-s.writes:
			if err := protocol.WriteMessage(w, b); err != nil {
				return err
			}
		}
	}
}

func (s *windowSession) sendControl(m feedback) {
	var b []byte
	if s.flight != nil {
		b = m.compact()
	} else {
		frame := m.encode()
		b = frame[:]
	}
	select {
	case s.writes <- b:
	default:
		s.cancel(errors.New("UDP window feedback backlog exceeded"))
	}
}

func (s *windowSession) release(id uint64) {
	if s.flight != nil {
		s.flight.release(s.tx[id].size)
	} else {
		<-s.slots
	}
	delete(s.tx, id)
}

func (s *windowSession) discard(id uint64) {
	if p := s.rx[id]; p != nil {
		s.rxBytes -= p.size
		delete(s.rx, id)
	}
}

func (s *windowSession) assembly(k windowKey, now time.Time) *incoming {
	if k.id <= s.latestID && s.latestID-k.id >= historySize {
		s.discard(k.id)
		return nil
	}
	if p := s.rx[k.id]; p != nil {
		if p.windowKey != k || !now.Before(p.expires) {
			return nil
		}
		return p
	}
	// Allow reordering across successive flights, but never allocate state
	// for unbounded numbers of incomplete packets or obsolete IDs.
	if s.flight != nil {
		if len(s.rx) >= 2*maxFlight || s.rxBytes+k.size > 2*maxFlightBytes {
			return nil
		}
	} else if len(s.rx) >= 2*flightLimit {
		return nil
	}
	s.latestID = max(s.latestID, k.id)
	p := &incoming{windowKey: k, expires: now.Add(windowLifetime)}
	for i := 0; i < k.blocks(); i++ {
		p.missing.set(i)
	}
	s.rx[k.id] = p
	s.rxBytes += k.size
	return p
}

func (s *windowSession) onPart(part windowPart, now time.Time) []byte {
	if s.completed[part.id%historySize] == part.id {
		return nil
	}
	p := s.assembly(part.windowKey, now)
	if p == nil {
		return nil
	}
	if p.data == nil {
		p.data = make([]byte, p.size)
	}
	if !p.add(part) {
		return nil
	}
	s.discard(p.id)
	s.completed[p.id%historySize] = p.id
	if !p.reportAt.IsZero() {
		s.sendControl(feedback{windowKey: p.windowKey, kind: reply, round: p.round})
	}
	return p.data
}

func (s *windowSession) onControl(m feedback, now time.Time) {
	if m.kind == reply {
		p := s.tx[m.id]
		if p == nil || !p.waiting || p.windowKey != m.windowKey || p.round != m.round {
			return
		}
		if s.flight != nil && p.round == 0 && !p.fallback {
			s.flight.feedback(m.missing != (holes{}), now)
		}
		if m.missing == (holes{}) || p.round >= maxRepairs {
			if s.flight != nil && m.missing != (holes{}) {
				s.flight.pressure(now)
			}
			s.release(m.id)
			return
		}
		p.round++
		p.cursor, p.missing, p.waiting = 0, m.missing, false
		if s.flight != nil {
			p.planWindows(1)
		}
		return
	}
	if s.completed[m.id%historySize] == m.id {
		m.kind = reply
		s.sendControl(m)
		return
	}
	p := s.assembly(m.windowKey, now)
	if p != nil && p.reportAt.IsZero() && m.round >= p.round {
		// A reliable marker can overtake the last windows in the QUIC queue.
		p.round = m.round
		p.reportAt = now.Add(reorderGrace)
	}
}

func (s *windowSession) advance(p *outgoing, now time.Time) error {
	// Limit each burst so incoming frames and other messages get a turn.
	for range 8 {
		var frame []byte
		var next int
		if s.flight == nil {
			frame, next = p.nextWindow()
		} else if len(p.plan) > 0 {
			frame, next = p.compactWindow(min(s.budget(), p.ceiling))
			if frame == nil {
				// Even one block won't fit. Send the original packet over
				// the reliable stream, then poll using the same ID.
				if err := s.streamPacket(largeStream, p.id, p.data); err != nil {
					if errors.Is(err, ErrQueueFull) {
						s.flight.pressure(now)
						s.retryAt = now.Add(time.Millisecond)
						return nil
					}
					return err
				}
				p.fallback = true
				p.plan = nil
			}
		}
		if frame == nil {
			s.sendControl(feedback{windowKey: p.windowKey, kind: poll, round: p.round})
			p.waiting = true
			break
		}
		err := s.submit(frame)
		switch {
		case err == nil:
			s.sent.Add(1)
			if s.flight == nil {
				p.cursor = next
			} else if next == p.plan[0].end {
				p.plan = p.plan[1:]
			} else {
				p.plan[0].first = next
			}
		case errors.Is(err, ErrQueueFull):
			if s.flight != nil {
				s.flight.pressure(now)
			}
			s.retryAt = now.Add(time.Millisecond)
			return nil
		case errors.Is(err, ErrOversize):
			if s.flight != nil {
				// Admission raced a budget change. Retry this offset with
				// strictly fewer bytes, including on a selective repair.
				p.ceiling = len(frame) - 1
				continue
			}
			// Never change the block size after handing data to QUIC.
			if p.tag == wideTag && p.cursor == 0 && p.round == 0 {
				p.tag = narrowTag
				continue
			}
			s.release(p.id)
			return nil
		default:
			return err
		}
	}
	return nil
}

func (s *windowSession) run() error {
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	var pending []byte
	for s.ctx.Err() == nil {
		now := time.Now()
		var wake time.Time
		schedule := func(t time.Time) {
			if wake.IsZero() || t.Before(wake) {
				wake = t
			}
		}
		for id, p := range s.rx {
			if !now.Before(p.expires) {
				s.discard(id)
				continue
			}
			schedule(p.expires)
			if !p.reportAt.IsZero() {
				if now.Before(p.reportAt) {
					schedule(p.reportAt)
				} else {
					s.sendControl(feedback{windowKey: p.windowKey, kind: reply, round: p.round, missing: p.missing})
					p.reportAt = time.Time{}
					if p.round == maxRepairs {
						s.discard(id)
					}
				}
			}
		}
		for id, p := range s.tx {
			if !now.Before(p.expires) {
				if s.flight != nil {
					s.flight.pressure(now)
				}
				s.release(id)
				continue
			}
			schedule(p.expires)
			if p.waiting {
				continue
			}
			if !now.Before(s.retryAt) {
				if err := s.advance(p, now); err != nil {
					return err
				}
			}
			if !p.waiting {
				if now.Before(s.retryAt) {
					schedule(s.retryAt)
				} else {
					schedule(now)
				}
			}
		}
		var tick <-chan time.Time
		if !wake.IsZero() {
			timer.Reset(time.Until(wake))
			tick = timer.C
		}
		// Apply backpressure only to incoming data. A slow local reader
		// must not stop feedback, outgoing repairs or deadline handling.
		parts, streamParts := s.parts, s.streamParts
		var deliver chan []byte
		if pending != nil {
			parts, streamParts = nil, nil
			deliver = s.received
		}
		select {
		case <-s.ctx.Done():
			return context.Cause(s.ctx)
		case data := <-s.large:
			s.nextID++
			if s.nextID == 0 || (s.flight != nil && s.nextID > quicvarint.Max) {
				return errors.New("UDP window sequence exhausted")
			}
			p := &outgoing{windowKey: windowKey{wideTag, s.nextID, len(data)}, data: data, expires: time.Now().Add(windowLifetime)}
			if s.flight != nil {
				p.tag, p.ceiling = adaptiveTag, protocol.MaxUDPPayload
				_, _, stride := s.flight.snapshot()
				p.planWindows(stride)
			}
			s.tx[s.nextID] = p
		case part := <-parts:
			pending = s.onPart(part, time.Now())
			if pending != nil {
				s.delivered.Add(1)
			}
		case part := <-streamParts:
			s.streamBytes.Add(-int64(len(part.data)))
			if part.tag == frameTag {
				if s.accept(part.id) {
					pending = part.data
				}
			} else {
				pending = s.onPart(part, time.Now())
			}
			if pending != nil {
				s.delivered.Add(1)
			}
		case deliver <- pending:
			pending = nil
		case control := <-s.controls:
			s.onControl(control, time.Now())
		case <-tick:
		}
		timer.Stop()
	}
	return context.Cause(s.ctx)
}
