package delivery

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"

	"github.com/quic-go/quic-go/quicvarint"
	"github.com/mty194911-cm/movgoo/internal/protocol"
)

const (
	pollV2      byte = 0x10
	ackV2       byte = 0x20
	nackV2      byte = 0x30
	largeStream byte = 0x40
	smallStream byte = 0x50
)

var errCompact = errors.New("invalid adaptive UDP control record")

func parseAdaptive(frame []byte, limit int) (windowPart, bool) {
	if len(frame) < 6 || frame[0] != adaptiveTag {
		return windowPart{}, false
	}
	id, width, err := quicvarint.Parse(frame[1:])
	if err != nil || id == 0 || len(frame) <= 4+width {
		return windowPart{}, false
	}
	h := frame[1+width:]
	k := windowKey{adaptiveTag, id, int(binary.BigEndian.Uint16(h))}
	data := h[3:]
	start := int(h[2]) * k.step()
	end := start + len(data)
	if k.size <= limit || k.size > protocol.MaxUDPPayload || len(data) > 3*k.step() || end > k.size || (end != k.size && end%k.step() != 0) {
		return windowPart{}, false
	}
	return windowPart{k, start, data}, true
}

func recordHeader(kind byte, id uint64, size, extra int) []byte {
	b := make([]byte, 1, 3+quicvarint.Len(id)+extra)
	b[0] = kind
	b = quicvarint.Append(b, id)
	return binary.BigEndian.AppendUint16(b, uint16(size))
}

// Return the largest whole-block prefix that fits. Only the packet's last
// block may be truncated. Commit the cursor only after QUIC accepts the frame.
func (p *outgoing) compactWindow(budget int) ([]byte, int) {
	span := p.plan[0]
	start := span.first * p.step()
	available := budget - 4 - quicvarint.Len(p.id)
	for j := span.end; j > span.first; j-- {
		end := min(j*p.step(), p.size)
		if end-start <= available {
			b := recordHeader(adaptiveTag, p.id, p.size, 1+end-start)
			b = append(b, byte(span.first))
			return append(b, p.data[start:end]...), j
		}
	}
	return nil, 0
}

func (m feedback) compact() []byte {
	kind, n := pollV2, 0
	if m.kind == reply {
		kind = ackV2
		if m.missing != (holes{}) {
			kind, n = nackV2, (m.blocks()+7)/8
		}
	}
	return append(recordHeader(kind|m.round, m.id, m.size, n), m.missing[:n]...)
}

func (s *windowSession) readAdaptive() error {
	r := bufio.NewReader(s.stream)
	for {
		code, err := r.ReadByte()
		if err != nil {
			return err
		}
		id, err := quicvarint.Read(r)
		if err != nil {
			return err
		}
		var size [2]byte
		if _, err = io.ReadFull(r, size[:]); err != nil {
			return err
		}
		k := windowKey{adaptiveTag, id, int(binary.BigEndian.Uint16(size[:]))}
		if id == 0 || k.size > protocol.MaxUDPPayload || (code == smallStream) != (k.size <= s.limit) {
			return errCompact
		}
		if code == largeStream || code == smallStream {
			data := make([]byte, k.size)
			if _, err = io.ReadFull(r, data); err != nil {
				return err
			}
			if code == smallStream {
				k.tag = frameTag
			}
			// A paused UDP consumer must not prevent reading ACKs for the
			// opposite direction. Buffer one full flight plus the small queue.
			// Beyond that apply UDP overload semantics. A large packet's
			// poll still requests repair if its data could not be queued.
			if s.streamBytes.Add(int64(k.size)) <= maxFlightBytes+pendingPackets*MaxPayload {
				select {
				case s.streamParts <- windowPart{k, 0, data}:
					continue
				default:
				}
			}
			s.streamBytes.Add(-int64(k.size))
			continue
		}
		m := feedback{windowKey: k, round: code & 15, kind: reply}
		if m.round > maxRepairs {
			return errCompact
		}
		switch code & 0xf0 {
		case pollV2:
			m.kind = poll
		case ackV2:
		case nackV2:
			n := k.blocks()
			if _, err = io.ReadFull(r, m.missing[:(n+7)/8]); err != nil {
				return err
			}
			if m.missing == (holes{}) {
				return errCompact
			}
			for i := n; i%8 != 0; i++ {
				if m.missing.has(i) {
					return errCompact
				}
			}
		default:
			return errCompact
		}
		select {
		case s.controls <- m:
		case <-s.ctx.Done():
			return context.Cause(s.ctx)
		}
	}
}

// Use the original ID after a path change, so even previously delivered
// fragments or small replicas cannot cause a second local delivery.
func (s *windowSession) streamPacket(kind byte, id uint64, data []byte) error {
	// Leave room for pending polls and replies even under stream pressure.
	if len(s.writes) >= cap(s.writes)/2 {
		return ErrQueueFull
	}
	buf := append(recordHeader(kind, id, len(data), len(data)), data...)
	select {
	case s.writes <- buf:
		return nil
	case <-s.ctx.Done():
		return context.Cause(s.ctx)
	default:
		return ErrQueueFull
	}
}
