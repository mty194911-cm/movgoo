package delivery

import (
	"encoding/binary"
	"net/http"
	"time"

	"github.com/mty194911-cm/movgoo/internal/protocol"
)

const (
	windowHeader      = "Movgoo-UDP-Window"
	wideTag      byte = 2
	narrowTag    byte = 3
	windowPrefix      = 13
	poll         byte = 0x10
	reply        byte = 0x11
	maxRepairs        = 5
)

func OfferSliding(h http.Header) { h.Set(windowHeader, "sliding-v1") }

func SlidingOffered(h http.Header) bool {
	v := h.Values(windowHeader)
	return len(v) == 1 && v[0] == "sliding-v1"
}

type windowKey struct {
	tag  byte
	id   uint64
	size int
}

func (k windowKey) valid(limit int) bool {
	return (k.tag == wideTag || k.tag == narrowTag) && k.id != 0 && k.size > limit && k.size <= protocol.MaxUDPPayload
}

func (k windowKey) step() int {
	if k.tag == narrowTag {
		return 320
	}
	return 400
}

func (k windowKey) blocks() int { return (k.size + k.step() - 1) / k.step() }

// One bit per step, including the final partial block. At 320 bytes per
// step even a maximum UDP payload fits in 205 bits.
type holes [26]byte

func (h *holes) has(i int) bool { return h[i/8]&(1<<(i%8)) != 0 }
func (h *holes) set(i int)      { h[i/8] |= 1 << (i % 8) }
func (h *holes) clear(i int)    { h[i/8] &^= 1 << (i % 8) }

type windowPart struct {
	windowKey
	offset int
	data   []byte
}

func parseWindow(frame []byte, limit int) (windowPart, bool) {
	if len(frame) <= windowPrefix {
		return windowPart{}, false
	}
	k := windowKey{frame[0], binary.BigEndian.Uint64(frame[1:9]), int(binary.BigEndian.Uint16(frame[9:11]))}
	offset := int(binary.BigEndian.Uint16(frame[11:13]))
	data := frame[windowPrefix:]
	end := offset + len(data)
	if !k.valid(limit) || offset%k.step() != 0 || len(data) > 3*k.step() || end > k.size || (end != k.size && end%k.step() != 0) {
		return windowPart{}, false
	}
	return windowPart{k, offset, data}, true
}

// The reliable stream carries only round markers and hole maps. Markers
// allow the receiver to request data even if every DATAGRAM was lost.
type feedback struct {
	windowKey
	kind, round byte
	missing     holes
}

type controlFrame [13 + len(holes{})]byte

func (m feedback) encode() (b controlFrame) {
	b[0], b[1], b[12] = m.kind, m.tag, m.round
	binary.BigEndian.PutUint64(b[2:10], m.id)
	binary.BigEndian.PutUint16(b[10:12], uint16(m.size))
	copy(b[13:], m.missing[:])
	return b
}

func (b controlFrame) decode(limit int) (feedback, bool) {
	m := feedback{
		windowKey: windowKey{b[1], binary.BigEndian.Uint64(b[2:10]), int(binary.BigEndian.Uint16(b[10:12]))},
		kind:      b[0], round: b[12],
	}
	copy(m.missing[:], b[13:])
	if !m.valid(limit) || m.round > maxRepairs || (m.kind != poll && m.kind != reply) || (m.kind == poll && m.missing != (holes{})) {
		return feedback{}, false
	}
	for i := m.blocks(); i < len(m.missing)*8; i++ {
		if m.missing.has(i) {
			return feedback{}, false
		}
	}
	return m, true
}

type outgoing struct {
	windowKey
	plan     []blockSpan
	ceiling  int
	fallback bool
	data     []byte
	expires  time.Time
	round    byte
	waiting  bool
	cursor   int
	missing  holes
}

// The initial pass advances one block per three-block window. A repair
// instead coalesces adjacent missing blocks without repeating covered bytes.
func (p *outgoing) nextWindow() ([]byte, int) {
	i, n := p.cursor, p.blocks()
	if p.round > 0 {
		for i < n && !p.missing.has(i) {
			i++
		}
	}
	if i >= n {
		return nil, n
	}
	end := min(i+3, n)
	next := i + 1
	if p.round > 0 {
		end = i + 1
		for end < n && end < i+3 && p.missing.has(end) {
			end++
		}
		next = end
	} else if end == n {
		next = n
	}
	offset := i * p.step()
	data := p.data[offset:min(end*p.step(), p.size)]
	f := make([]byte, windowPrefix+len(data))
	f[0] = p.tag
	binary.BigEndian.PutUint64(f[1:9], p.id)
	binary.BigEndian.PutUint16(f[9:11], uint16(p.size))
	binary.BigEndian.PutUint16(f[11:13], uint16(offset))
	copy(f[windowPrefix:], data)
	return f, next
}

type incoming struct {
	windowKey
	data              []byte
	expires, reportAt time.Time
	round             byte
	missing           holes
}

func (p *incoming) add(part windowPart) bool {
	step := p.step()
	for pos := part.offset; pos < part.offset+len(part.data); pos += step {
		i := pos / step
		if p.missing.has(i) {
			copy(p.data[pos:min(pos+step, p.size)], part.data[pos-part.offset:])
			p.missing.clear(i)
		}
	}
	return p.missing == (holes{})
}
