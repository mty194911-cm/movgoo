package delivery

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// The pipe carries feedback independently of the lossy datagram path.
func slidingPair(t *testing.T, submit func([]byte, func([]byte) error) error) (context.Context, *Endpoint, *Endpoint) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	t.Cleanup(cancel)
	left, right := net.Pipe()
	toLeft, toRight := make(chan []byte, 512), make(chan []byte, 512)
	a := datagramPipe{Conn: left, in: toLeft, out: toRight}
	b := datagramPipe{Conn: right, in: toRight, out: toLeft}
	sender := StartSliding(ctx, a, func(frame []byte) error {
		return submit(frame, a.SendDatagram)
	}, MaxPayload, func() { left.Close() })
	t.Cleanup(sender.Close)
	receiver := StartSliding(ctx, b, b.SendDatagram, MaxPayload, func() { right.Close() })
	t.Cleanup(receiver.Close)
	return ctx, sender, receiver
}

func slidingPayload(size int) []byte {
	p := make([]byte, size)
	for i := range p {
		p[i] = byte(i*31 + i/257)
	}
	return p
}

type windowRange struct{ offset, length int }

func TestSlidingWindowDelivery(t *testing.T) {
	for _, tc := range []struct {
		name            string
		size            int
		narrow, reverse bool
		drop            []int // Indices of windows lost on the initial pass.
		repairs         []windowRange
	}{
		{name: "first-large", size: 993},
		{name: "exact", size: 1200},
		{name: "one-byte-over", size: 1201},
		{name: "aligned", size: 1600},
		{name: "clipped", size: 1601},
		{name: "maximum", size: 65507},
		{name: "path-limit", size: 1921, narrow: true},
		{name: "reverse-and-replay", size: 3201, reverse: true},
		{name: "overlap-covers-loss", size: 3201, drop: []int{1, 2}},
		{name: "two-gaps", size: 5600, drop: []int{1, 2, 3, 7, 8, 9}, repairs: []windowRange{{1200, 400}, {3600, 400}}},
		{name: "missing-tail", size: 3201, drop: []int{6}, repairs: []windowRange{{3200, 1}}},
		{name: "narrow-gap", size: 2400, narrow: true, drop: []int{1, 2, 3}, repairs: []windowRange{{960, 320}}},
		{name: "complete-loss", size: 3201, drop: []int{0, 1, 2, 3, 4, 5, 6}, repairs: []windowRange{{0, 1200}, {1200, 1200}, {2400, 801}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tag, width := byte(2), 1200
			if tc.narrow {
				tag, width = 3, 960
			}
			var windows []windowRange
			for offset := 0; ; offset += width / 3 {
				windows = append(windows, windowRange{offset, min(width, tc.size-offset)})
				if offset+width >= tc.size {
					break
				}
			}
			want := slidingPayload(tc.size)
			var frames [][]byte
			var mu sync.Mutex
			ctx, sender, receiver := slidingPair(t, func(frame []byte, send func([]byte) error) error {
				mu.Lock()
				defer mu.Unlock()
				frames = append(frames, bytes.Clone(frame))
				i := len(frames) - 1
				if tc.narrow {
					if i == 0 {
						return ErrOversize
					}
					i--
				}
				if slices.Contains(tc.drop, i) {
					return nil
				}
				if tc.reverse && i < len(windows) {
					if i == len(windows)-1 {
						for range 2 {
							for j := i; j >= 0; j-- {
								if err := send(frames[j]); err != nil {
									return err
								}
							}
						}
					}
					return nil
				}
				return send(frame)
			})
			p := bytes.Clone(want)
			if err := sender.Send(p); err != nil {
				t.Fatal(err)
			}
			clear(p)
			got, err := receiver.Receive(ctx)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("received %d of %d bytes: %v", len(got), len(want), err)
			}
			wait, stop := context.WithTimeout(ctx, 65*time.Millisecond)
			defer stop()
			if _, err := receiver.Receive(wait); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("duplicate delivery or association closed: %v", err)
			}
			sender.Close()
			if tc.narrow {
				if len(frames) == 0 || len(frames[0]) != 1213 || frames[0][0] != 2 {
					t.Fatal("missing full-width attempt")
				}
				frames = frames[1:]
			}
			expected := append(windows, tc.repairs...)
			if len(frames) != len(expected) {
				t.Fatalf("submitted %d frames, want %d initial and %d repair", len(frames), len(windows), len(tc.repairs))
			}
			var id uint64
			for i, r := range expected {
				f := frames[i]
				if len(f) != 13+r.length || f[0] != tag {
					t.Fatalf("frame %d: length %d or tag inconsistent with %+v", i, len(f), r)
				}
				if i == 0 {
					id = binary.BigEndian.Uint64(f[1:9])
				}
				if id == 0 || binary.BigEndian.Uint64(f[1:9]) != id || int(binary.BigEndian.Uint16(f[9:11])) != tc.size || int(binary.BigEndian.Uint16(f[11:13])) != r.offset || !bytes.Equal(f[13:], want[r.offset:r.offset+r.length]) {
					t.Fatalf("frame %d: header %x or data inconsistent with %+v", i, f[:13], r)
				}
			}
		})
	}
}

func TestSlidingBusyRetryAndSmallCopies(t *testing.T) {
	var mu sync.Mutex
	var large, small [][]byte
	ctx, sender, receiver := slidingPair(t, func(frame []byte, send func([]byte) error) error {
		mu.Lock()
		defer mu.Unlock()
		if len(frame) > 0 && frame[0] == 1 {
			small = append(small, bytes.Clone(frame))
		} else {
			large = append(large, bytes.Clone(frame))
			if len(large) <= 2 {
				return ErrQueueFull
			}
		}
		return send(frame)
	})
	if err := sender.Send(make([]byte, 65508)); !errors.Is(err, ErrOversize) {
		t.Fatalf("oversize: %v", err)
	}
	for _, size := range []int{1201, 992} {
		p := slidingPayload(size)
		if err := sender.Send(p); err != nil {
			t.Fatal(err)
		}
		got, err := receiver.Receive(ctx)
		if err != nil || !bytes.Equal(got, p) {
			t.Fatalf("received %d of %d bytes: %v", len(got), size, err)
		}
	}
	wait, stop := context.WithTimeout(ctx, 60*time.Millisecond)
	defer stop()
	if _, err := receiver.Receive(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("extra delivery: %v", err)
	}
	sender.Close()
	if len(large) != 4 || !bytes.Equal(large[0], large[1]) || !bytes.Equal(large[0], large[2]) {
		t.Fatalf("busy window was not retried in place (%d attempts)", len(large))
	}
	if len(small) != 3 || !bytes.Equal(small[0], small[1]) || !bytes.Equal(small[1], small[2]) {
		t.Fatalf("small packet submitted %d times, want three identical copies", len(small))
	}
}

func TestSlidingQueueBoundAndPeerClose(t *testing.T) {
	entered := make(chan struct{})
	var once sync.Once
	ctx, sender, receiver := slidingPair(t, func([]byte, func([]byte) error) error {
		once.Do(func() { close(entered) })
		return ErrQueueFull
	})
	p := slidingPayload(1500)
	for range 4 {
		if err := sender.Send(p); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("no submitted window")
	}
	if err := sender.Send(p); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("fifth outstanding packet: %v", err)
	}
	receiver.Close()
	select {
	case <-sender.Context().Done():
	case <-ctx.Done():
		t.Fatal("stuck retrying after peer closed")
	}
	if err := sender.Send(p); err == nil {
		t.Fatal("closed sender accepted a packet")
	}
}

func TestSlidingRepairLimit(t *testing.T) {
	var attempts atomic.Int32
	ctx, sender, receiver := slidingPair(t, func(frame []byte, send func([]byte) error) error {
		if len(frame) > 0 && frame[0] == 1 {
			return send(frame)
		}
		attempts.Add(1)
		return nil
	})
	if err := sender.Send(slidingPayload(1200)); err != nil {
		t.Fatal(err)
	}
	wait, stop := context.WithTimeout(ctx, 400*time.Millisecond)
	defer stop()
	if _, err := receiver.Receive(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lost packet was delivered or association closed: %v", err)
	}
	if n := attempts.Load(); n != 6 {
		t.Fatalf("submitted %d frames, want one initial plus five repairs", n)
	}
	if err := sender.Send([]byte("alive")); err != nil {
		t.Fatal(err)
	}
	if got, err := receiver.Receive(ctx); err != nil || string(got) != "alive" {
		t.Fatalf("association after repair limit: %q, %v", got, err)
	}
}

func TestSlidingRejectsMalformedWindows(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		tag                  byte
		id                   uint64
		size, offset, length int
	}{
		{"unknown-tag", 4, 1, 1200, 0, 1200},
		{"zero-id", 2, 0, 1200, 0, 1200},
		{"small", 2, 1, 992, 0, 992},
		{"oversize", 2, 1, 65508, 0, 1200},
		{"empty", 2, 1, 1200, 0, 0},
		{"unaligned", 2, 1, 1200, 1, 1199},
		{"partial-interior", 2, 1, 1200, 0, 399},
		{"overrun", 2, 1, 1200, 800, 401},
		{"wide-overflow", 2, 1, 1600, 0, 1600},
		{"narrow-overflow", 3, 1, 1280, 0, 1280},
	} {
		frame := make([]byte, 13+tc.length)
		frame[0] = tc.tag
		binary.BigEndian.PutUint64(frame[1:9], tc.id)
		binary.BigEndian.PutUint16(frame[9:11], uint16(tc.size))
		binary.BigEndian.PutUint16(frame[11:13], uint16(tc.offset))
		if _, ok := parseWindow(frame, MaxPayload); ok {
			t.Errorf("accepted %s", tc.name)
		}
	}
}

func TestSlidingFeedbackValidation(t *testing.T) {
	valid := feedback{windowKey: windowKey{narrowTag, 1, 65507}, kind: reply, round: 5}
	valid.missing.set(204)
	if got, ok := valid.encode().decode(MaxPayload); !ok || got != valid {
		t.Fatalf("maximum tail feedback: %+v, %t", got, ok)
	}
	for name, mutate := range map[string]func(*feedback){
		"unknown-kind":    func(m *feedback) { m.kind = 0xff },
		"unknown-tag":     func(m *feedback) { m.tag = 0xff },
		"zero-id":         func(m *feedback) { m.id = 0 },
		"excess-round":    func(m *feedback) { m.round = 6 },
		"poll-with-holes": func(m *feedback) { m.kind = poll },
		"past-end":        func(m *feedback) { m.missing.set(205) },
	} {
		m := valid
		mutate(&m)
		if _, ok := m.encode().decode(MaxPayload); ok {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestSlidingExpiredFlightsReleaseCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		left, right := net.Pipe()
		defer right.Close()
		wire := datagramPipe{Conn: left}
		sender := StartSliding(t.Context(), wire, func([]byte) error { return nil }, MaxPayload, func() { left.Close() })
		defer sender.Close()
		payload := slidingPayload(1200)
		for range 4 {
			if err := sender.Send(payload); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		time.Sleep(5*time.Second - time.Millisecond)
		if err := sender.Send(payload); !errors.Is(err, ErrQueueFull) {
			t.Fatalf("released before timeout: %v", err)
		}
		time.Sleep(2 * time.Millisecond)
		synctest.Wait()
		for range 4 {
			if err := sender.Send(payload); err != nil {
				t.Fatalf("release after timeout: %v", err)
			}
		}
	})
}

func TestSlidingSlowReaderAllowsReverseRepair(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		ctx, slow, peer := slidingPair(t, func(frame []byte, send func([]byte) error) error {
			if attempts.Add(1) == 1 {
				return nil // Lose the entire first pass in the reverse direction.
			}
			return send(frame)
		})

		// Fill the local receive queue, then leave one reassembled packet pending.
		count := cap(slow.received) + 1
		for i := range count {
			if err := peer.Send(bytes.Repeat([]byte{byte(i)}, 1200)); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		if len(slow.received) != count-1 || slow.Stats().Delivered != uint64(count) {
			t.Fatalf("slow reader did not reach backpressure: %+v", slow.Stats())
		}
		want := slidingPayload(1200)
		if err := slow.Send(want); err != nil {
			t.Fatal(err)
		}
		got, err := peer.Receive(ctx)
		if err != nil || !bytes.Equal(got, want) || attempts.Load() != 2 {
			t.Fatalf("reverse repair under backpressure: %d bytes, %d attempts, %v", len(got), attempts.Load(), err)
		}
		for i := range count {
			got, err := slow.Receive(ctx)
			if err != nil || !bytes.Equal(got, bytes.Repeat([]byte{byte(i)}, 1200)) {
				t.Fatalf("draining packet %d: %d bytes, %v", i, len(got), err)
			}
		}
	})
}

func TestSlidingStaleAssemblyCannotComplete(t *testing.T) {
	s := windowSession{rx: make(map[uint64]*incoming)}
	now := time.Now()
	old := windowKey{wideTag, 1, 1200}
	if s.assembly(old, now) == nil {
		t.Fatal("initial assembly rejected")
	}
	newer := windowKey{wideTag, 1 + historySize, 1200}
	if s.assembly(newer, now) == nil {
		t.Fatal("newer assembly rejected")
	}
	if s.assembly(old, now) != nil || s.rx[old.id] != nil {
		t.Fatal("obsolete assembly survived a full history window")
	}
}
