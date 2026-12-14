package delivery

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/quic-go/quic-go/quicvarint"
)

type budgetPipe struct {
	datagramPipe
	budget *atomic.Int32
}

func (p budgetPipe) MovgooDatagramBudget() int { return int(p.budget.Load()) }

func adaptivePair(t *testing.T, budget *atomic.Int32, submit func([]byte, func([]byte) error) error) (*Endpoint, *Endpoint) {
	t.Helper()
	left, right := net.Pipe()
	toLeft, toRight := make(chan []byte, 1024), make(chan []byte, 1024)
	a := datagramPipe{Conn: left, in: toLeft, out: toRight}
	b := datagramPipe{Conn: right, in: toRight, out: toLeft}
	var wire DuplexStream = a
	if budget != nil {
		wire = budgetPipe{a, budget}
	}
	sender := StartAdaptive(t.Context(), wire, func(frame []byte) error {
		return submit(frame, a.SendDatagram)
	}, MaxPayload, func() { left.Close() })
	t.Cleanup(sender.Close)
	receiver := StartAdaptive(t.Context(), b, b.SendDatagram, MaxPayload, func() { right.Close() })
	t.Cleanup(receiver.Close)
	return sender, receiver
}

// Run inside synctest. Let delayed copies and feedback settle before inspecting
// the wire or starting another independent loss pattern.
func adaptiveExchange(t *testing.T, sender, receiver *Endpoint, want []byte) {
	t.Helper()
	p := bytes.Clone(want)
	if err := sender.Send(p); err != nil {
		t.Fatal(err)
	}
	clear(p)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	got, err := receiver.Receive(ctx)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("received %d of %d bytes: %v", len(got), len(want), err)
	}
	wait, stop := context.WithTimeout(ctx, 80*time.Millisecond)
	defer stop()
	if _, err := receiver.Receive(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("extra delivery or closed endpoint: %v", err)
	}
	synctest.Wait()
}

// Decode the wire independently of the production parser and count how many
// times each 400-byte block (including a partial tail) was protected.
func adaptiveCoverage(t *testing.T, frames [][]byte, want []byte) []int {
	t.Helper()
	counts := make([]int, (len(want)+399)/400)
	var id uint64
	for i, frame := range frames {
		if len(frame) < 2 || frame[0] != 4 {
			t.Fatalf("invalid adaptive tag or length for frame %d", i)
		}
		n, width, err := quicvarint.Parse(frame[1:])
		if err != nil || n == 0 || width != quicvarint.Len(n) || (i > 0 && n != id) {
			t.Fatalf("invalid varint ID %d for frame %d: %v", n, i, err)
		}
		id = n
		h := frame[1+width:]
		if len(h) <= 3 || int(binary.BigEndian.Uint16(h)) != len(want) {
			t.Fatalf("invalid original length in frame %d", i)
		}
		offset := int(h[2]) * 400
		body := h[3:]
		end := offset + len(body)
		if len(body) > 1200 || end > len(want) || (end != len(want) && end%400 != 0) || !bytes.Equal(body, want[offset:end]) {
			t.Fatalf("invalid frame %d at offset %d length %d", i, offset, len(body))
		}
		for pos := offset; pos < end; pos += 400 {
			counts[pos/400]++
		}
	}
	return counts
}

func TestAdaptiveInitialCoverage(t *testing.T) {
	for _, size := range []int{993, 1199, 1200, 1201, 1600, 1601, 65507} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var frames [][]byte
				sender, receiver := adaptivePair(t, nil, func(frame []byte, send func([]byte) error) error {
					frames = append(frames, bytes.Clone(frame))
					return send(frame)
				})
				if err := sender.Send(make([]byte, 65508)); !errors.Is(err, ErrOversize) {
					t.Fatalf("oversize: %v", err)
				}
				want := slidingPayload(size)
				adaptiveExchange(t, sender, receiver, want)
				for i, n := range adaptiveCoverage(t, frames, want) {
					if n != 3 {
						t.Fatalf("block %d protected %d times, want 3", i, n)
					}
				}
			})
		})
	}
}

func TestAdaptiveSmallVarintBoundaries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var frames [][]byte
		sender, receiver := adaptivePair(t, nil, func(frame []byte, send func([]byte) error) error {
			frames = append(frames, bytes.Clone(frame))
			return send(frame)
		})
		for i := 1; i <= 65; i++ {
			frames = nil
			want := slidingPayload(992)
			if i == 1 {
				want = nil
			}
			adaptiveExchange(t, sender, receiver, want)
			if len(frames) == 0 {
				t.Fatal("small packet bypassed datagrams")
			}
			for _, f := range frames {
				if len(f) < 2 || f[0] != 1 {
					t.Fatalf("small packet %d: invalid header", i)
				}
				id, n, err := quicvarint.Parse(f[1:])
				if err != nil || id != uint64(i) || n != quicvarint.Len(id) || !bytes.Equal(f[1+n:], want) {
					t.Fatalf("small packet %d: ID %d, width %d, err %v", i, id, n, err)
				}
			}
		}
	})
}

func TestAdaptiveAdvertisedBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var budget atomic.Int32
		budget.Store(1205)
		var frames [][]byte
		sender, receiver := adaptivePair(t, &budget, func(frame []byte, send func([]byte) error) error {
			if len(frame) > int(budget.Load()) {
				t.Errorf("submitted %d bytes against advertised budget %d", len(frame), budget.Load())
				return ErrOversize
			}
			frames = append(frames, bytes.Clone(frame))
			return send(frame)
		})
		for _, limit := range []int32{1205, 805, 405, 404, 1, 1205} {
			budget.Store(limit)
			frames = nil
			want := slidingPayload(3200)
			adaptiveExchange(t, sender, receiver, want)
			if limit >= 405 {
				for block, n := range adaptiveCoverage(t, frames, want) {
					if n == 0 {
						t.Fatalf("budget %d left block %d uncovered", limit, block)
					}
				}
			}
			adaptiveExchange(t, sender, receiver, slidingPayload(992))
		}
	})
}

func TestAdaptiveUnexpectedPathShrink(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		size, firstOK, limit int
	}{
		{"two-blocks", 3201, 0, 805},
		{"one-block", 3201, 0, 405},
		{"fallback", 65507, 0, 404},
		{"partial-fallback", 4800, 1, 404},
		{"small-fallback", 992, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var frames [][]byte
				var rejected int
				sender, receiver := adaptivePair(t, nil, func(frame []byte, send func([]byte) error) error {
					if len(frames) >= tc.firstOK && len(frame) > tc.limit {
						rejected++
						return ErrOversize
					}
					frames = append(frames, bytes.Clone(frame))
					return send(frame)
				})
				want := slidingPayload(tc.size)
				adaptiveExchange(t, sender, receiver, want)
				if rejected == 0 {
					t.Fatal("did not exercise path shrink")
				}
				if tc.limit >= 405 {
					for i, n := range adaptiveCoverage(t, frames, want) {
						if n == 0 {
							t.Fatalf("datagram path abandoned at block %d", i)
						}
					}
				}
			})
		})
	}
}

func TestAdaptiveFeedbackChangesCoverage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var frames [][]byte
		var loseHead atomic.Bool
		sender, receiver := adaptivePair(t, nil, func(frame []byte, send func([]byte) error) error {
			frames = append(frames, bytes.Clone(frame))
			if loseHead.Load() {
				_, width, err := quicvarint.Parse(frame[1:])
				if err == nil && len(frame) > 4+width && frame[3+width] == 0 {
					return nil
				}
			}
			return send(frame)
		})
		want := slidingPayload(6000)
		for i := 1; i <= 33; i++ {
			frames = nil
			adaptiveExchange(t, sender, receiver, want)
			coverage := adaptiveCoverage(t, frames, want)
			if i <= 16 {
				for j, n := range coverage {
					if n != 3 {
						t.Fatalf("packet %d, block %d has only %d copies", i, j, n)
					}
				}
			} else if coverage[0] < 2 || coverage[len(coverage)-1] < 2 {
				t.Fatalf("packet %d lacks edge protection: %v", i, coverage)
			}
			if i == 33 && coverage[len(coverage)/2] != 1 {
				t.Fatalf("clean path retained redundant center: %v", coverage)
			}
			if n := sender.Stats().StrideBlocks; n != min(3, 1+i/16) {
				t.Fatalf("stride after %d clean packets = %d", i, n)
			}
		}
		loseHead.Store(true)
		if err := sender.Send(want); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		// The first pass is lost at the head. Allow the repair through.
		loseHead.Store(false)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		got, err := receiver.Receive(ctx)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("repaired packet: %d bytes, %v", len(got), err)
		}
		synctest.Wait()
		if n := sender.Stats().StrideBlocks; n != 1 {
			t.Fatalf("stride after loss = %d", n)
		}
	})
}

func TestAdaptiveFlightPressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var busy atomic.Bool
		var gate chan struct{}
		sender, receiver := adaptivePair(t, nil, func(frame []byte, send func([]byte) error) error {
			if busy.Load() {
				return ErrQueueFull
			}
			if gate != nil {
				<-gate
			}
			return send(frame)
		})
		if s := sender.Stats(); s.FlightLimit != 8 || s.FlightBytes != 0 {
			t.Fatalf("initial state: %+v", s)
		}
		for n := 8; n <= 9; n++ {
			gate = make(chan struct{})
			unblock := sync.OnceFunc(func() { close(gate) })
			defer unblock()
			for i := range n {
				if err := sender.Send(slidingPayload(1200)); err != nil {
					t.Fatalf("flight %d/%d: %v", i+1, n, err)
				}
			}
			if err := sender.Send(slidingPayload(1200)); !errors.Is(err, ErrQueueFull) {
				t.Fatalf("exceeded %d flights: %v", n, err)
			}
			if got := sender.Stats().FlightBytes; got != n*1200 {
				t.Fatalf("flight bytes = %d, want %d", got, n*1200)
			}
			unblock()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			for range n {
				got, err := receiver.Receive(ctx)
				if err != nil || !bytes.Equal(got, slidingPayload(1200)) {
					t.Fatalf("clean flight: %d bytes, %v", len(got), err)
				}
			}
			cancel()
			time.Sleep(100 * time.Millisecond)
			synctest.Wait()
			if s := sender.Stats(); s.FlightLimit != n+1 || s.FlightBytes != 0 {
				t.Fatalf("after full clean flight of %d: %+v", n, s)
			}
		}
		gate = make(chan struct{})
		unblock := sync.OnceFunc(func() { close(gate) })
		defer unblock()
		for range 7 {
			if err := sender.Send(slidingPayload(65507)); err != nil {
				t.Fatal(err)
			}
		}
		if err := sender.Send(slidingPayload(64000)); err != nil {
			t.Fatal(err)
		}
		if err := sender.Send(slidingPayload(1740)); !errors.Is(err, ErrQueueFull) {
			t.Fatalf("accepted 512 KiB + 1: %v", err)
		}
		if err := sender.Send(slidingPayload(1739)); err != nil {
			t.Fatalf("exact 512 KiB: %v", err)
		}
		if n := sender.Stats().FlightBytes; n != 512<<10 {
			t.Fatalf("reserved %d bytes", n)
		}
		busy.Store(true)
		unblock()
		time.Sleep(5 * time.Millisecond)
		synctest.Wait()
		if s := sender.Stats(); s.FlightLimit < 4 || s.FlightLimit > 5 {
			t.Fatalf("busy limit: %+v", s)
		}
	})
}

func TestAdaptiveMalformedWindows(t *testing.T) {
	for name, f := range map[string][]byte{
		"empty":          nil,
		"wrong-tag":      append([]byte{2, 1, 4, 176, 0}, make([]byte, 1200)...),
		"truncated-id":   {4, 0xc0, 1, 2, 3, 4},
		"zero-id":        append([]byte{4, 0, 4, 176, 0}, make([]byte, 1200)...),
		"no-data":        {4, 1, 4, 176, 0},
		"small":          append([]byte{4, 1, 3, 224, 0}, make([]byte, 992)...),
		"oversize":       append([]byte{4, 1, 255, 228, 0}, make([]byte, 400)...),
		"outside":        {4, 1, 4, 176, 3, 1},
		"short-interior": {4, 1, 4, 176, 0, 1},
		"too-wide":       append([]byte{4, 1, 6, 64, 0}, make([]byte, 1600)...),
	} {
		if _, ok := parseAdaptive(f, MaxPayload); ok {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestAdaptiveMalformedControl(t *testing.T) {
	for name, record := range map[string][]byte{
		"unknown-code":      {0x60, 1, 4, 176},
		"invalid-round":     {0x16, 1, 4, 176},
		"zero-id":           {0x10, 0, 4, 176},
		"oversize":          {0x10, 1, 255, 228},
		"large-as-small":    {0x50, 1, 4, 176},
		"small-as-large":    {0x40, 1, 3, 224},
		"empty-nack":        {0x30, 1, 4, 176, 0},
		"out-of-range-hole": {0x30, 1, 4, 176, 8},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				left, right := net.Pipe()
				defer right.Close()
				wire := datagramPipe{Conn: left}
				s := StartAdaptive(t.Context(), wire, wire.SendDatagram, MaxPayload, func() { left.Close() })
				defer s.Close()
				if _, err := right.Write(record); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if cause := context.Cause(s.Context()); !errors.Is(cause, errCompact) {
					t.Fatalf("control failure: %v", cause)
				}
			})
		})
	}
}

func TestAdaptiveBudgetShrinkDuringRepair(t *testing.T) {
	for _, limit := range []int{405, 404} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var attempts []int
				sender, receiver := adaptivePair(t, nil, func(frame []byte, send func([]byte) error) error {
					attempts = append(attempts, len(frame))
					if len(attempts) <= 3 {
						return nil
					} // Lose all three initial copies.
					if len(frame) > limit {
						return ErrOversize
					}
					return send(frame)
				})
				adaptiveExchange(t, sender, receiver, slidingPayload(1200))
				want := []int{1205, 1205, 1205, 1205, 805, 405}
				if limit == 405 {
					want = append(want, 405, 405)
				}
				if !slices.Equal(attempts, want) {
					t.Fatalf("repair attempts %v, want %v", attempts, want)
				}
				if n := sender.Stats().FlightBytes; n != 0 {
					t.Fatalf("repair leaked %d reserved bytes", n)
				}
			})
		})
	}
}

func TestAdaptiveSlowFallbackReaderDoesNotBlockReverseACK(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var budget atomic.Int32
		budget.Store(1) // Force all small packets onto the reliable stream.
		peer, slow := adaptivePair(t, &budget, func([]byte, func([]byte) error) error {
			t.Error("small packet escaped the stream fallback")
			return ErrOversize
		})
		var seen [64]bool
		for i := range seen {
			if err := peer.Send(bytes.Repeat([]byte{byte(i)}, 992)); err != nil {
				t.Fatalf("small packet %d: %v", i, err)
			}
		}
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()

		// The ACK travels behind all 64 stream records. Keep the slow side
		// unread until it arrives, well before the five-second flight expiry.
		adaptiveExchange(t, slow, peer, slidingPayload(3201))
		if s := slow.Stats(); s.FlightBytes != 0 {
			t.Fatalf("reverse ACK blocked by unread stream packets: %+v", s)
		}

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		for range seen {
			got, err := slow.Receive(ctx)
			if err != nil || len(got) != 992 || int(got[0]) >= len(seen) || seen[got[0]] || !bytes.Equal(got, bytes.Repeat(got[:1], 992)) {
				t.Fatalf("missing, duplicate or corrupt small packet: %d bytes, %v", len(got), err)
			}
			seen[got[0]] = true
		}
		if _, err := slow.Receive(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("extra small delivery or closed association: %v", err)
		}
	})
}
