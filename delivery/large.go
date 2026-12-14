package delivery

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/mty194911-cm/movgoo/capsule"
)

const streamHeader = "Movgoo-UDP-Stream"

func OfferLarge(header http.Header) { header.Set(streamHeader, "capsule-v1") }

func LargeOffered(header http.Header) bool {
	values := header.Values(streamHeader)
	return len(values) == 1 && values[0] == "capsule-v1"
}

type DuplexStream interface {
	Stream
	io.Writer
}

// StartHybrid retains compatibility with peers that only offer capsule-v1.
func StartHybrid(ctx context.Context, stream DuplexStream, submit func([]byte) error, limit int, abort func()) *Endpoint {
	return start(ctx, stream, submit, limit, abort, stream, noWindows)
}

func (e *Endpoint) startCapsules(w io.Writer) {
	// A stalled stream must not block the datagram sender or grow an unbounded
	// backlog of large packets. A slow consumer backpressures the stream reader.
	e.large = make(chan []byte, 4)
	e.received = make(chan []byte)
	e.workers.Go(func() {
		for {
			select {
			case <-e.ctx.Done():
				return
			case frame := <-e.large:
				if err := capsule.WriteDatagramBuffer(w, frame); err != nil {
					e.cancel(err)
					return
				}
			}
		}
	})
	e.workers.Go(func() {
		reader := bufio.NewReader(e.stream)
		for {
			p, err := capsule.ReadPacket(reader)
			if err == nil && len(p) <= e.limit {
				err = errors.New("small packet on large UDP stream")
			}
			if !e.enqueueReceived(p, err) {
				return
			}
		}
	})
	e.workers.Go(func() {
		for e.enqueueReceived(e.readDatagram(e.ctx)) {
		}
	})
}

func (e *Endpoint) enqueueReceived(p []byte, err error) bool {
	if err != nil {
		e.cancel(err)
		return false
	}
	select {
	case e.received <- p:
		return true
	case <-e.ctx.Done():
		return false
	}
}

func (e *Endpoint) sendLarge(p []byte) error {
	if e.large == nil || len(p) > capsule.MaxUDPPayload {
		return ErrOversize
	}
	if err := context.Cause(e.ctx); err != nil {
		return err
	}
	if e.adaptive() {
		if !e.slide.flight.reserve(len(p)) {
			return ErrQueueFull
		}
		e.large <- bytes.Clone(p)
		return nil
	}
	if e.slide != nil {
		select {
		case e.slide.slots <- struct{}{}:
			e.large <- bytes.Clone(p)
			return nil
		default:
			return ErrQueueFull
		}
	}
	frame := make([]byte, capsule.MaxHeaderSize+len(p))
	copy(frame[capsule.MaxHeaderSize:], p)
	select {
	case e.large <- frame:
		return nil
	default:
		return ErrQueueFull
	}
}
