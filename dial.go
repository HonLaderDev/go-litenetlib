package litenetlib

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"net"
	"sync/atomic"
	"time"

	"github.com/HonLaderDev/go-litenetlib/internal/protocol"
)

// UpstreamDialer is an interface for anything compatible with net.Dialer.
type UpstreamDialer interface {
	DialContext(ctx context.Context, network, address string) (net.Conn, error)
}

// Ping sends a ping to an address and returns the response obtained. If
// successful, a non-nil response byte slice containing the data is returned.
// If the ping failed, an error is returned describing the failure. Note that
// the packet sent to the server may be lost due to the nature of UDP. If this
// is the case, an error is returned which implies a timeout occurred. Ping
// will time out after 5 seconds.
func Ping(address string) ([]byte, error) {
	var d Dialer
	return d.Ping(address)
}

// PingTimeout sends a ping to an address and returns the response obtained. If
// successful, a non-nil response byte slice containing the data is returned.
// If the ping failed, an error is returned describing the failure. Note that
// the packet sent to the server may be lost due to the nature of UDP. If this
// is the case, an error is returned which implies a timeout occurred.
// PingTimeout will time out after the duration passed.
func PingTimeout(address string, timeout time.Duration) ([]byte, error) {
	var d Dialer
	return d.PingTimeout(address, timeout)
}

// PingContext sends a ping to an address and returns the response obtained. If
// successful, a non-nil response byte slice containing the data is returned.
// If the ping failed, an error is returned describing the failure. Note that
// the packet sent to the server may be lost due to the nature of UDP. If this
// is the case, PingContext could last indefinitely, hence a timeout should
// always be attached to the context passed. PingContext cancels as soon as the
// deadline expires.
func PingContext(ctx context.Context, address string) ([]byte, error) {
	var d Dialer
	return d.PingContext(ctx, address)
}

// Dial attempts to dial a LiteNetLib connection to the address passed. The
// address may be either an IP address or a hostname, combined with a port that
// is separated with ':'. Dial will attempt to dial a connection within 10
// seconds. If not all packets are received after that, the connection will
// time out and an error will be returned. Dial fills out a Dialer struct with a
// default error logger.
func Dial(address string) (*Conn, error) {
	var d Dialer
	return d.Dial(address)
}

// DialTimeout attempts to dial a LiteNetLib connection to the address passed.
// The address may be either an IP address or a hostname, combined with a port
// that is separated with ':'. DialTimeout will attempt to dial a connection
// within the timeout duration passed. If not all packets are received after
// that, the connection will time out and an error will be returned.
func DialTimeout(address string, timeout time.Duration) (*Conn, error) {
	var d Dialer
	return d.DialTimeout(address, timeout)
}

// DialContext attempts to dial a LiteNetLib connection to the address passed.
// The address may be either an IP address or a hostname, combined with a port
// that is separated with ':'. DialContext will use the deadline (ctx.Deadline)
// of the context.Context passed for the maximum amount of time that the dialing
// can take. DialContext will terminate as soon as possible when the
// context.Context is closed.
func DialContext(ctx context.Context, address string) (*Conn, error) {
	var d Dialer
	return d.DialContext(ctx, address)
}

// Dialer allows dialing a LiteNetLib connection with specific configuration,
// such as connection data, packet layers, and the logger used.
type Dialer struct {
	// Key is optional LiteNetLib connection data sent in the connect request.
	//
	// For C# AcceptIfKey compatibility, store a LiteNetLib-encoded string here
	// with encodeConnectionString or DataWriter.PutString.
	Key []byte

	// PingData is the LiteNetLib payload sent by Ping.
	PingData []byte

	// ErrorLog is a logger that errors from packet decoding are logged to. By
	// default, ErrorLog is set to a new slog.Logger with a slog.Handler that
	// is always disabled. Error messages are thus not logged by default.
	ErrorLog *slog.Logger

	// UpstreamDialer is a dialer that will override the default dialer for
	// opening outgoing connections. The default is a net.Dial("udp", ...).
	UpstreamDialer UpstreamDialer

	// Timeout bounds Dial's connection handshake when DialContext is not used.
	Timeout time.Duration

	// ChannelsCount is the number of LiteNetLib channels requested during the
	// connection handshake. If zero, the default channel count is used.
	ChannelsCount byte

	// ExtraPacketLayer transforms raw packets before they are sent or received.
	ExtraPacketLayer PacketLayer

	// DisconnectTimeout controls how long the peer waits before timing out.
	DisconnectTimeout time.Duration
}

var dialerID atomic.Int32

func encodeConnectionString(key string) []byte {
	w := NewDataWriterSize(4 + len(key))
	w.PutString(key)
	return w.CopyBytes()
}

// Ping sends a ping to an address and returns the response obtained. If
// successful, a non-nil response byte slice containing the data is returned.
// If the ping failed, an error is returned describing the failure. Note that
// the packet sent to the server may be lost due to the nature of UDP. If this
// is the case, an error is returned which implies a timeout occurred. Ping
// will time out after 5 seconds.
func (d Dialer) Ping(address string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return d.PingContext(ctx, address)
}

// PingTimeout sends a ping to an address and returns the response obtained. If
// successful, a non-nil response byte slice containing the data is returned.
// If the ping failed, an error is returned describing the failure. Note that
// the packet sent to the server may be lost due to the nature of UDP. If this
// is the case, an error is returned which implies a timeout occurred.
// PingTimeout will time out after the duration passed.
func (d Dialer) PingTimeout(address string, timeout time.Duration) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return d.PingContext(ctx, address)
}

// PingContext sends a ping to an address and returns the response obtained. If
// successful, a non-nil response byte slice containing the data is returned.
// If the ping failed, an error is returned describing the failure. Note that
// the packet sent to the server may be lost due to the nature of UDP. If this
// is the case, PingContext could last indefinitely, hence a timeout should
// always be attached to the context passed. PingContext cancels as soon as the
// deadline expires.
func (d Dialer) PingContext(ctx context.Context, address string) ([]byte, error) {
	return d.pingContext(ctx, address, d.PingData)
}

// Dial attempts to dial a LiteNetLib connection to the address passed. The
// address may be either an IP address or a hostname, combined with a port that
// is separated with ':'. Dial will attempt to dial a connection within 10
// seconds. If not all packets are received after that, the connection will
// timeout and an error will be returned.
func (d Dialer) Dial(address string) (*Conn, error) {
	timeout := d.Timeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return d.DialContext(ctx, address)
}

// DialTimeout attempts to dial a LiteNetLib connection to the address passed.
// The address may be either an IP address or a hostname, combined with a port
// that is separated with ':'. DialTimeout will attempt to dial a connection
// within the timeout duration passed. If not all packets are received after
// that, the connection will time out and an error will be returned.
func (d Dialer) DialTimeout(address string, timeout time.Duration) (*Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return d.DialContext(ctx, address)
}

// DialContext attempts to dial a LiteNetLib connection to the address passed.
// The address may be either an IP address or a hostname, combined with a port
// that is separated with ':'. DialContext will use the deadline (ctx.Deadline)
// of the context.Context passed for the maximum amount of time that the dialing
// can take. DialContext will terminate as soon as possible when the
// context.Context is closed.
func (d Dialer) DialContext(ctx context.Context, address string) (*Conn, error) {
	d = d.normalize()
	nc, err := d.dial(ctx, address)
	if err != nil {
		return nil, d.error("dial", err)
	}
	return d.connect(ctx, nc)
}

func (d Dialer) normalize() Dialer {
	if d.ErrorLog == nil {
		d.ErrorLog = slog.New(slog.DiscardHandler)
	}
	if d.ChannelsCount == 0 {
		d.ChannelsCount = 1
	}
	if d.DisconnectTimeout == 0 {
		d.DisconnectTimeout = 5 * time.Second
	}
	if d.Key != nil {
		d.Key = append([]byte(nil), d.Key...)
	}
	if d.PingData != nil {
		d.PingData = append([]byte(nil), d.PingData...)
	}
	return d
}

// connect runs the LiteNetLib connection handshake over an already-dialed UDP
// net.Conn. Splitting UDP dialing from protocol negotiation lets ping queries
// reuse the same Dialer.dial path.
func (d Dialer) connect(ctx context.Context, nc net.Conn) (*Conn, error) {
	pc := connectedPacketConn{Conn: nc, remote: nc.RemoteAddr()}
	conf := ListenConfig{
		Key:               d.Key,
		ErrorLog:          d.ErrorLog,
		ChannelsCount:     d.ChannelsCount,
		ExtraPacketLayer:  d.ExtraPacketLayer,
		DisconnectTimeout: d.DisconnectTimeout,
	}
	conn := newConn(pc, nc.RemoteAddr(), conf, nil)
	conn.localID = dialerID.Add(1)
	if conn.localID == 0 {
		conn.localID = rand.Int32()
	}
	conn.connectTime = nowTicks()
	conn.connectData = append([]byte(nil), d.Key...)
	conn.state.Store(uint32(ConnectionStateOutgoing))

	req, err := protocol.MakeConnectRequest(d.Key, nc.LocalAddr(), conn.connectTime, conn.localID)
	if err != nil {
		_ = conn.Close()
		return conn, d.error("dial", err)
	}
	if err := conn.writeRaw(req.Data); err != nil {
		_ = conn.Close()
		return conn, d.error("dial", err)
	}

	errc := make(chan error, 1)
	go conn.readLoop(errc)
	select {
	case <-ctx.Done():
		_ = conn.Close()
		return conn, d.error("dial", ctx.Err())
	case err := <-errc:
		_ = conn.Close()
		return conn, d.error("dial", err)
	case <-conn.ctx.Done():
		err := context.Cause(conn.ctx)
		_ = conn.Close()
		return conn, d.error("dial", err)
	case <-conn.connected:
		_ = nc.SetDeadline(time.Time{})
		return conn, nil
	}
}

// error wraps the error passed resulting from an operation in a *net.OpError.
func (d Dialer) error(op string, err error) *net.OpError {
	return &net.OpError{Op: op, Net: "litenetlib", Err: err}
}

// dial dials a connection to an address and assigns the deadline of the context
// to the connection.
func (d Dialer) dial(ctx context.Context, address string) (net.Conn, error) {
	dial := (&net.Dialer{}).DialContext
	if d.UpstreamDialer != nil {
		dial = d.UpstreamDialer.DialContext
	}
	conn, err := dial(ctx, "udp", address)
	if err != nil {
		return nil, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	return conn, nil
}

type connectedPacketConn struct {
	net.Conn
	remote net.Addr
}

func (c connectedPacketConn) ReadFrom(b []byte) (int, net.Addr, error) {
	n, err := c.Conn.Read(b)
	return n, c.remote, err
}

func (c connectedPacketConn) WriteTo(b []byte, _ net.Addr) (int, error) {
	return c.Conn.Write(b)
}
