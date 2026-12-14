package h3

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"net/netip"
	"syscall"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

// Path pins a client socket to a selected source and interface. Its
// lifetime extends beyond the dial context and ends when the path is revoked.
type Path struct {
	Source   netip.Addr
	Control  func(string, string, syscall.RawConn) error
	Lifetime context.Context
	Release  func()
}

func Dial(ctx context.Context, address string, config *tls.Config) (*http3.ClientConn, tls.ConnectionState, error) {
	conn, state, _, err := DialPath(ctx, address, config, nil)
	return conn, state, err
}

func DialPath(ctx context.Context, address string, config *tls.Config, path *Path) (*http3.ClientConn, tls.ConnectionState, func() quic.ConnectionStats, error) {
	peer, err := netip.ParseAddrPort(address)
	if err != nil {
		return nil, tls.ConnectionState{}, nil, err
	}
	network, source := "udp4", netip.IPv4Unspecified()
	if peer.Addr().Is6() {
		network, source = "udp6", netip.IPv6Unspecified()
	}
	listen := net.ListenConfig{}
	if path != nil {
		source, listen.Control = path.Source, path.Control
	}
	socket, err := listen.ListenPacket(ctx, network, netip.AddrPortFrom(source, 0).String())
	if err != nil {
		return nil, tls.ConnectionState{}, nil, err
	}
	carrier := &quic.Transport{Conn: socket}
	var stopPath func() bool
	if path != nil {
		stopPath = context.AfterFunc(path.Lifetime, func() { socket.Close() })
	}
	cleanup := func() {
		_ = carrier.Close()
		_ = socket.Close()
		if path != nil {
			stopPath()
			path.Release()
		}
	}
	config = config.Clone()
	config.MinVersion = tls.VersionTLS13
	config.NextProtos = []string{http3.NextProtoH3}
	conn, err := carrier.Dial(ctx, net.UDPAddrFromAddrPort(peer), config, quicConfig())
	if err != nil {
		cleanup()
		return nil, tls.ConnectionState{}, nil, err
	}
	context.AfterFunc(conn.Context(), cleanup)
	h3 := http3.Transport{EnableDatagrams: true}
	return h3.NewClientConn(conn), conn.ConnectionState().TLS, conn.ConnectionStats, nil
}

func quicConfig() *quic.Config {
	return &quic.Config{
		HandshakeIdleTimeout: 3 * time.Second,
		MaxIdleTimeout:       30 * time.Second,
		MaxIncomingStreams:   64,
		EnableDatagrams:      true,
		// quic-go defaults to 1280, with a 1200-byte fallback on smaller paths.
		DisablePathMTUDiscovery: true,
	}
}

type Listener struct {
	server   *http3.Server
	carrier  *quic.Transport
	listener *quic.Listener
}

func Listen(socket *net.UDPConn, config *tls.Config, handler http.Handler, bind func(context.Context, func()) context.Context) (*Listener, error) {
	config = config.Clone()
	config.MinVersion = tls.VersionTLS13
	carrier := &quic.Transport{Conn: socket}
	listener, err := carrier.Listen(http3.ConfigureTLSConfig(config), quicConfig())
	if err != nil {
		carrier.Close()
		return nil, err
	}
	server := &http3.Server{
		Handler:         handler,
		EnableDatagrams: true,
		MaxHeaderBytes:  8 * 1024,
		ConnContext: func(ctx context.Context, conn *quic.Conn) context.Context {
			return bind(ctx, func() { conn.CloseWithError(0, "") })
		},
	}
	return &Listener{server: server, carrier: carrier, listener: listener}, nil
}

func (l *Listener) Serve() error { return l.server.ServeListener(l.listener) }

func (l *Listener) Close() {
	_ = l.listener.Close()
	_ = l.server.Close()
	_ = l.carrier.Close()
}
