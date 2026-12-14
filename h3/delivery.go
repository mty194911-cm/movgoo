package h3

import (
	"context"
	"errors"
	"io"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/mty194911-cm/movgoo/delivery"
)

type DatagramStream interface {
	delivery.Stream
	io.Writer
	CancelRead(quic.StreamErrorCode)
	CancelWrite(quic.StreamErrorCode)
}

func AbortStream(stream DatagramStream) {
	code := quic.StreamErrorCode(http3.ErrCodeRequestCanceled)
	stream.CancelRead(code)
	stream.CancelWrite(code)
}

func datagramSender(stream DatagramStream) func([]byte) error {
	send := stream.SendDatagram
	if wire, ok := stream.(interface{ MovgooTryDatagram([]byte) error }); ok {
		send = wire.MovgooTryDatagram
	}
	return func(packet []byte) error {
		err := send(packet)
		if _, tooLarge := errors.AsType[*quic.DatagramTooLargeError](err); tooLarge {
			return delivery.ErrOversize
		}
		if errors.Is(err, quic.ErrWouldBlock) {
			return delivery.ErrQueueFull
		}
		return err
	}
}

func AdaptiveDatagrams(ctx context.Context, stream DatagramStream, limit int) *delivery.Endpoint {
	return delivery.StartAdaptive(ctx, stream, datagramSender(stream), limit, func() { AbortStream(stream) })
}

func SlidingDatagrams(ctx context.Context, stream DatagramStream, limit int) *delivery.Endpoint {
	return delivery.StartSliding(ctx, stream, datagramSender(stream), limit, func() { AbortStream(stream) })
}

func Datagrams(ctx context.Context, stream DatagramStream, limit int, large bool) *delivery.Endpoint {
	submit := datagramSender(stream)
	abort := func() { AbortStream(stream) }
	if large {
		return delivery.StartHybrid(ctx, stream, submit, limit, abort)
	}
	return delivery.Start(ctx, stream, submit, limit, abort)
}
