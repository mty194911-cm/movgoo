// Package protocol holds the wire constants and framing helpers shared by
// the capsule and delivery packages.
package protocol

import (
	"errors"
	"io"
	"net/http"
	"strconv"
)

const (
	// Conservative single-datagram payload for a peer that advertises no limit.
	MaxDatagramPayload      = 1000
	MaxUDPPayload           = 65507
	DatagramOverheadReserve = 80
	DatagramLimitHeader     = "Movgoo-Datagram-Limit"
)

// PeerDatagramLimit keeps the original 1000-byte budget with an older peer.
func PeerDatagramLimit(header http.Header) (int, error) {
	values := header.Values(DatagramLimitHeader)
	if len(values) == 0 {
		return MaxDatagramPayload, nil
	}
	if len(values) == 1 {
		n, err := strconv.ParseUint(values[0], 10, 16)
		if err == nil && n > 0 && n <= 1452-DatagramOverheadReserve {
			return int(n), nil
		}
	}
	return 0, errors.New("invalid datagram payload limit")
}

// WriteMessage requires a single write to accept the whole message. Retrying
// a short write could send a second datagram or interleave framed data.
func WriteMessage(w io.Writer, data []byte) error {
	n, err := w.Write(data)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}
