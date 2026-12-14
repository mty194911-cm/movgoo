package capsule

import (
	"bufio"
	"errors"
	"io"
	"net/http"

	"github.com/quic-go/quic-go/quicvarint"

	"github.com/mty194911-cm/movgoo/internal/protocol"
)

const (
	MaxUDPPayload = protocol.MaxUDPPayload
	MaxHeaderSize = 6 // type, four-byte length, and payload tag
)

var ErrOversize = errors.New("UDP payload exceeds capsule budget")

func OffersCapsules(header http.Header) bool {
	values := header.Values("Capsule-Protocol")
	return len(values) == 1 && values[0] == "?1"
}

func Offer(header http.Header) {
	header.Set("Movgoo-Mode", "capsule")
	header.Set("Capsule-Protocol", "?1")
}

func Confirmed(response *http.Response) bool {
	modes := response.Header.Values("Movgoo-Mode")
	return len(modes) == 1 && modes[0] == "capsule" && OffersCapsules(response.Header) &&
		response.Header.Get("Content-Length") == "" && response.Header.Get("Content-Type") == "" &&
		len(response.TransferEncoding) == 0
}

// ReadDatagram reads one RFC 9297 DATAGRAM capsule into a caller-owned buffer.
// The Movgoo datagram payload starts with a zero byte.
func ReadDatagram(r *bufio.Reader, payload []byte) (int, error) {
	size, err := readHeader(r, len(payload))
	if err != nil {
		return 0, err
	}
	n, err := io.ReadFull(r, payload[:size])
	return n, capsuleReadError(err)
}

// ReadPacket gives the caller ownership of the payload without an intermediate copy.
func ReadPacket(r *bufio.Reader) ([]byte, error) {
	size, err := readHeader(r, MaxUDPPayload)
	if err != nil {
		return nil, err
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, capsuleReadError(err)
	}
	return payload, nil
}

func readHeader(r *bufio.Reader, capacity int) (int, error) {
	for {
		if _, err := r.Peek(1); err != nil {
			return 0, err
		}
		kind, err := quicvarint.Read(r)
		if err != nil {
			return 0, capsuleReadError(err)
		}
		length, err := quicvarint.Read(r)
		if err != nil {
			return 0, capsuleReadError(err)
		}
		if kind != 0 {
			if _, err := io.CopyN(io.Discard, r, int64(length)); err != nil {
				return 0, capsuleReadError(err)
			}
			continue
		}
		if length == 0 || length > MaxUDPPayload+1 || length-1 > uint64(capacity) {
			return 0, errors.New("invalid datagram capsule length")
		}
		tag, err := r.ReadByte()
		if err != nil {
			return 0, capsuleReadError(err)
		}
		if tag != 0 {
			return 0, errors.New("invalid datagram capsule payload type")
		}
		return int(length - 1), nil
	}
}

func capsuleReadError(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// WriteDatagram serializes a complete datagram before writing or flushing it.
func WriteDatagram(w io.Writer, payload []byte, scratch []byte) error {
	if len(payload) > MaxUDPPayload {
		return ErrOversize
	}
	frame := append(appendHeader(scratch[:0], len(payload)), payload...)
	return protocol.WriteMessage(w, frame)
}

// WriteDatagramBuffer writes a frame using reserved space before the payload.
// buffer begins with MaxHeaderSize bytes of headroom.
func WriteDatagramBuffer(w io.Writer, buffer []byte) error {
	size := len(buffer) - MaxHeaderSize
	if size < 0 || size > MaxUDPPayload {
		return errors.New("invalid UDP capsule buffer length")
	}
	start := MaxHeaderSize - 2 - quicvarint.Len(uint64(size+1))
	appendHeader(buffer[start:start], size)
	return protocol.WriteMessage(w, buffer[start:])
}

func appendHeader(dst []byte, size int) []byte {
	dst = append(dst, 0)
	dst = quicvarint.Append(dst, uint64(size+1))
	return append(dst, 0)
}
