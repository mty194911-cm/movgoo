package capsule

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"
	"testing/iotest"

	"github.com/quic-go/quic-go/quicvarint"

	"github.com/mty194911-cm/movgoo/internal/testutil"
)

func TestDatagramCapsuleBoundaries(t *testing.T) {
	// Unknown type with a two-byte encoding precedes valid capsules.
	var wire bytes.Buffer
	wire.Write([]byte{0x40, 0x40, 1, 0xAA})
	packets := [][]byte{{}, {1, 2}, bytes.Repeat([]byte{3}, 4096)}
	for _, payload := range packets {
		testutil.RequireNoError(t, WriteDatagram(&wire, payload, nil))
	}
	r := bufio.NewReader(iotest.OneByteReader(&wire))
	out := make([]byte, 4096)
	for _, expected := range packets {
		n, err := ReadDatagram(r, out)
		if err != nil || !bytes.Equal(out[:n], expected) {
			t.Fatalf("read %d bytes, expected %d: %v", n, len(expected), err)
		}
	}
	if _, err := ReadDatagram(r, out); err != io.EOF {
		t.Fatalf("expected clean EOF at a capsule boundary: %v", err)
	}
}

func TestMalformedDatagramCapsules(t *testing.T) {
	large := quicvarint.Append([]byte{0}, MaxUDPPayload+2)
	for _, test := range []struct {
		name      string
		wire      []byte
		truncated bool
	}{
		{"type", []byte{0x40}, true},
		{"length", []byte{0, 0x40}, true},
		{"tag", []byte{0, 1}, true},
		{"data", []byte{0, 3, 0, 1}, true},
		{"discard", []byte{1, 4, 0}, true},
		{"empty capsule", []byte{0, 0}, false},
		{"invalid tag", []byte{0, 1, 1}, false},
		{"oversized", large, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := ReadDatagram(bufio.NewReader(bytes.NewReader(test.wire)), make([]byte, 4096))
			if err == nil || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) != test.truncated {
				t.Fatalf("malformed capsule returned %v", err)
			}
		})
	}
}

func TestDatagramBufferWireCompatibility(t *testing.T) {
	for _, size := range []int{0, 62, 63, 16382, 16383, MaxUDPPayload} {
		payload := bytes.Repeat([]byte{0x5a}, size)
		buffer := append(make([]byte, MaxHeaderSize, MaxHeaderSize+size), payload...)
		var expected, wire bytes.Buffer
		testutil.RequireNoError(t, WriteDatagram(&expected, payload, nil))
		testutil.RequireNoError(t, WriteDatagramBuffer(&wire, buffer))
		if !bytes.Equal(wire.Bytes(), expected.Bytes()) {
			t.Fatalf("%d-byte payload produced a different wire encoding", size)
		}
		got, err := ReadPacket(bufio.NewReader(&wire))
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("%d-byte payload read as %d bytes: %v", size, len(got), err)
		}
	}
}
