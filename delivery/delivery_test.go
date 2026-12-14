package delivery

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"
)

func TestLargeDatagramsRequireExplicitAgreement(t *testing.T) {
	header := make(http.Header)
	Offer(header, MaxPayload)
	if LargeOffered(header) {
		t.Fatal("legacy offer enabled stream delivery")
	}
	OfferLarge(header)
	if !LargeOffered(header) || header.Get("Movgoo-UDP-Stream") != "capsule-v1" {
		t.Fatalf("missing stream offer: %v", header)
	}
	header.Add("Movgoo-UDP-Stream", "capsule-v1")
	if LargeOffered(header) {
		t.Fatal("accepted duplicate stream offers")
	}
	header.Set("Movgoo-UDP-Stream", "unknown")
	if LargeOffered(header) {
		t.Fatal("accepted unknown stream version")
	}
}

type datagramPipe struct {
	net.Conn
	in  <-chan []byte
	out chan<- []byte
}

func (d datagramPipe) SendDatagram(frame []byte) error {
	select {
	case d.out <- bytes.Clone(frame):
		return nil
	default:
		return ErrQueueFull
	}
}

func (d datagramPipe) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	select {
	case frame := <-d.in:
		return frame, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestCopiesRecoverTwoDropsAndDeduplicate(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	left, right := net.Pipe()
	toRight := make(chan []byte, 8)
	a, b := datagramPipe{Conn: left, out: toRight}, datagramPipe{Conn: right, in: toRight}
	var observed []time.Time
	sender := Start(ctx, a, func(frame []byte) error {
		observed = append(observed, time.Now())
		id := binary.BigEndian.Uint64(frame[1:frameHeader])
		if id == 1 && len(observed) < 3 {
			return ErrQueueFull
		}
		return a.SendDatagram(frame)
	}, MaxPayload, func() { left.Close() })
	defer sender.Close()
	receiver := Start(ctx, b, b.SendDatagram, MaxPayload, func() { right.Close() })
	defer receiver.Close()
	for _, want := range []string{"survived two drops", "kept association open"} {
		if err := sender.Send([]byte(want)); err != nil {
			t.Fatal(err)
		}
		got, err := receiver.Receive(ctx)
		if err != nil || string(got) != want {
			t.Fatalf("received %q, %v; want %q", got, err, want)
		}
	}
	wait, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if _, err := receiver.Receive(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("duplicate escaped deduplication: %v", err)
	}
	sender.Close()
	if len(observed) != 6 || observed[1].Sub(observed[0]) < copyGap || observed[2].Sub(observed[1]) < copyGap {
		t.Fatalf("copies did not remain spaced: %v", observed)
	}
}

func TestQueueBoundAndClosedControl(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	left, right := net.Pipe()
	defer right.Close()
	wire := datagramPipe{Conn: left}
	entered := make(chan struct{})
	unblock := make(chan struct{})
	var once sync.Once
	endpoint := Start(ctx, wire, func([]byte) error {
		once.Do(func() { close(entered) })
		<-unblock
		return nil
	}, MaxPayload, func() { left.Close() })
	defer endpoint.Close()
	defer close(unblock)
	if err := endpoint.Send(nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("sender did not enqueue the first copy")
	}
	for range pendingPackets - 1 {
		if err := endpoint.Send(nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := endpoint.Send(nil); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("pending queue exceeded its bound: %v", err)
	}
	_ = right.Close()
	select {
	case <-endpoint.Context().Done():
	case <-ctx.Done():
		t.Fatal("closed control stream did not end the association")
	}
}
