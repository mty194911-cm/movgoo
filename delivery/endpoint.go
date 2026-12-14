// Package delivery sends redundant small datagrams and negotiated large packets.
package delivery

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go/quicvarint"
	"github.com/mty194911-cm/movgoo/internal/protocol"
)

const (
	modeHeader      = "Movgoo-Datagram-Delivery"
	mode            = "redundant-v1"
	frameHeader     = 9 // One format byte and a nonzero 64-bit sequence number.
	frameTag        = 1
	MaxPayload      = protocol.MaxDatagramPayload - frameHeader + 1
	MaxAssociations = 64
	pendingPackets  = 64
	historySize     = 1024
	copyCount       = 3
	copyGap         = 6 * time.Millisecond
	packetLifetime  = 250 * time.Millisecond
)

var (
	ErrQueueFull = errors.New("UDP delivery queue full")
	ErrOversize  = errors.New("UDP payload exceeds the negotiated datagram size")
)

func Offer(header http.Header, limit int) {
	header.Set("Movgoo-Mode", "datagram")
	header.Set(modeHeader, mode)
	header.Set(protocol.DatagramLimitHeader, strconv.Itoa(limit+frameHeader-1))
}

func Limit(header http.Header) (int, error) {
	encodings, modes := header.Values("Movgoo-Mode"), header.Values(modeHeader)
	if len(encodings) != 1 || encodings[0] != "datagram" || len(modes) != 1 || modes[0] != mode {
		return 0, errors.New("peer did not select redundant QUIC datagrams")
	}
	limit, err := protocol.PeerDatagramLimit(header)
	if err != nil || limit < frameHeader {
		return 0, errors.New("invalid redundant datagram size")
	}
	return min(MaxPayload, limit-frameHeader+1), nil
}

type Stream interface {
	io.Reader
	SendDatagram([]byte) error
	ReceiveDatagram(context.Context) ([]byte, error)
}

type Endpoint struct {
	ctx      context.Context
	cancel   context.CancelCauseFunc
	stream   Stream
	submit   func([]byte) error
	limit    int
	slots    chan struct{}
	input    chan *packet
	large    chan []byte
	slide    *windowSession
	received chan []byte
	workers  sync.WaitGroup
	abort    func()

	historyMu  sync.Mutex
	latest     uint64
	history    [historySize]uint64
	sent       atomic.Uint64
	delivered  atomic.Uint64
	duplicates atomic.Uint64
}

type Stats struct {
	Sent, Delivered, Duplicates            uint64
	FlightLimit, FlightBytes, StrideBlocks int
}

type windowMode byte

const (
	noWindows windowMode = iota
	slidingV1
	adaptiveV2
)

func Start(ctx context.Context, stream Stream, submit func([]byte) error, limit int, abort func()) *Endpoint {
	return start(ctx, stream, submit, limit, abort, nil, noWindows)
}

func start(ctx context.Context, stream Stream, submit func([]byte) error, limit int, abort func(), writer io.Writer, mode windowMode) *Endpoint {
	ctx, cancel := context.WithCancelCause(ctx)
	e := &Endpoint{
		ctx: ctx, cancel: cancel, stream: stream, submit: submit, limit: limit,
		slots: make(chan struct{}, pendingPackets), input: make(chan *packet, pendingPackets),
	}
	e.abort = sync.OnceFunc(abort)
	context.AfterFunc(ctx, e.abort)
	if mode != noWindows {
		e.startSliding(writer, mode == adaptiveV2)
	} else if writer != nil {
		e.startCapsules(writer)
	} else {
		e.workers.Go(func() {
			var unexpected [1]byte
			_, err := io.ReadFull(stream, unexpected[:])
			if err == nil {
				err = errors.New("unexpected data on UDP control stream")
			}
			e.cancel(err)
		})
	}
	e.workers.Go(func() { e.cancel(e.sendLoop()) })
	return e
}

func (e *Endpoint) Context() context.Context { return e.ctx }

func (e *Endpoint) Close() {
	e.cancel(net.ErrClosed)
	e.abort()
	e.workers.Wait()
}

func (e *Endpoint) Stats() Stats {
	stats := Stats{Sent: e.sent.Load(), Delivered: e.delivered.Load(), Duplicates: e.duplicates.Load()}
	if e.adaptive() {
		stats.FlightLimit, stats.FlightBytes, stats.StrideBlocks = e.slide.flight.snapshot()
	}
	return stats
}

func (e *Endpoint) adaptive() bool { return e.slide != nil && e.slide.flight != nil }

func (e *Endpoint) Send(payload []byte) error {
	if len(payload) > e.limit {
		return e.sendLarge(payload)
	}
	if err := context.Cause(e.ctx); err != nil {
		return err
	}
	select {
	case e.slots <- struct{}{}:
	default:
		return ErrQueueFull
	}
	frame := make([]byte, frameHeader+len(payload))
	frame[0] = frameTag
	copy(frame[frameHeader:], payload)
	now := time.Now()
	// Reservations count both queued and scheduled packets, so input has room.
	e.input <- &packet{frame: frame, due: now, expires: now.Add(packetLifetime)}
	return nil
}

func (e *Endpoint) Receive(ctx context.Context) ([]byte, error) {
	if e.received == nil {
		return e.readDatagram(ctx)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-e.ctx.Done():
		return nil, context.Cause(e.ctx)
	case packet := <-e.received:
		return packet, nil
	}
}

func (e *Endpoint) readDatagram(ctx context.Context) ([]byte, error) {
	for {
		if err := context.Cause(e.ctx); err != nil {
			return nil, err
		}
		frame, err := e.stream.ReceiveDatagram(ctx)
		if err != nil {
			return nil, err
		}
		if err := context.Cause(e.ctx); err != nil {
			return nil, err
		}
		if e.slide != nil && len(frame) > 0 && frame[0] != frameTag {
			parse := parseWindow
			if e.adaptive() {
				parse = parseAdaptive
			}
			if part, ok := parse(frame, e.limit); ok {
				select {
				case e.slide.parts <- part:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			continue
		}
		if len(frame) == 0 || frame[0] != frameTag {
			continue
		}
		var id uint64
		header := frameHeader
		if e.adaptive() {
			var n int
			id, n, err = quicvarint.Parse(frame[1:])
			if err != nil {
				continue
			}
			header = 1 + n
		} else {
			if len(frame) < frameHeader {
				continue
			}
			id = binary.BigEndian.Uint64(frame[1:frameHeader])
		}
		if len(frame)-header <= e.limit && e.accept(id) {
			e.delivered.Add(1)
			return frame[header:], nil
		}
	}
}

func (e *Endpoint) accept(id uint64) bool {
	e.historyMu.Lock()
	defer e.historyMu.Unlock()
	if id == 0 || id <= e.latest && e.latest-id >= historySize {
		return false
	}
	index := id % historySize
	if e.history[index] == id {
		e.duplicates.Add(1)
		return false
	}
	e.latest = max(e.latest, id)
	e.history[index] = id
	return true
}
