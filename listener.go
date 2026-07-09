package litenetlib

import (
	"encoding/binary"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HonLaderDev/go-litenetlib/internal/protocol"
)

// UpstreamPacketListener allows for a custom PacketListener implementation.
type UpstreamPacketListener interface {
	ListenPacket(network, address string) (net.PacketConn, error)
}

// ListenConfig may be used to pass additional configuration to a Listener.
type ListenConfig struct {
	// Key is optional connection data. When Key is non-empty, incoming
	// connection requests must carry matching raw bytes or a matching
	// LiteNetLib-encoded string; otherwise the request is rejected.
	Key []byte

	// ErrorLog is a logger that errors from packet decoding are logged to. By
	// default, ErrorLog is set to a new slog.Logger with a slog.Handler that
	// is always disabled. Error messages are thus not logged by default.
	ErrorLog *slog.Logger

	// UpstreamPacketListener adds an abstraction for net.ListenPacket.
	UpstreamPacketListener UpstreamPacketListener

	// ChannelsCount is the number of LiteNetLib channels accepted during the
	// connection handshake. If zero, the default channel count is used.
	ChannelsCount byte

	// ExtraPacketLayer transforms raw packets before they are sent or received.
	ExtraPacketLayer PacketLayer

	// DisconnectTimeout controls how long the peer waits before timing out.
	DisconnectTimeout time.Duration
}

// Listener implements a LiteNetLib connection listener. It follows the same
// methods as those implemented by the TCPListener in the net package. Listener
// implements the net.Listener interface.
type Listener struct {
	conf ListenConfig
	conn net.PacketConn

	closed   chan struct{}
	once     sync.Once
	incoming chan *Conn
	pongData atomic.Pointer[[]byte]

	conns sync.Map
	id    int32
}

var listenerID atomic.Int32

// Listen listens on the address passed and returns a listener that may be used
// to accept connections. If not successful, an error is returned. The address
// follows the same rules as those defined in the net.TCPListen() function.
// Specific features of the listener may be modified once it is returned, such
// as the used log, accepted key, or packet layer.
func Listen(address string) (*Listener, error) {
	var conf ListenConfig
	return conf.Listen(address)
}

// Listen listens on the address passed and returns a listener that may be used
// to accept connections. If not successful, an error is returned. The address
// follows the same rules as those defined in the net.TCPListen() function.
// Specific features of the listener may be modified once it is returned, such
// as the used log, accepted key, or packet layer.
func (conf ListenConfig) Listen(address string) (*Listener, error) {
	if conf.ErrorLog == nil {
		conf.ErrorLog = slog.New(slog.DiscardHandler)
	}
	if conf.ChannelsCount == 0 {
		conf.ChannelsCount = 1
	}
	if conf.DisconnectTimeout == 0 {
		conf.DisconnectTimeout = 5 * time.Second
	}

	var pc net.PacketConn
	var err error
	if conf.UpstreamPacketListener == nil {
		pc, err = net.ListenPacket("udp", address)
	} else {
		pc, err = conf.UpstreamPacketListener.ListenPacket("udp", address)
	}
	if err != nil {
		return nil, &net.OpError{Op: "listen", Net: "litenetlib", Err: err}
	}
	l := &Listener{
		conf:     conf,
		conn:     pc,
		closed:   make(chan struct{}),
		incoming: make(chan *Conn),
		id:       listenerID.Add(1),
	}
	if l.id == 0 {
		l.id = int32(rand.Int32())
	}
	l.pongData.Store(new([]byte))
	go l.listen()
	return l, nil
}

// Accept blocks until a connection can be accepted by the listener. If
// successful, Accept returns a connection that is ready to send and receive
// data. If not successful, a nil listener is returned and an error describing
// the problem.
func (l *Listener) Accept() (net.Conn, error) {
	conn, ok := <-l.incoming
	if !ok {
		return nil, &net.OpError{Op: "accept", Net: "litenetlib", Err: ErrListenerClosed}
	}
	return conn, nil
}

// Addr returns the address the Listener is bound to and listening for
// connections on.
func (l *Listener) Addr() net.Addr {
	return l.conn.LocalAddr()
}

// ID returns the unique ID of the listener. This ID is usually used by a
// client to identify a specific server during a single session.
func (l *Listener) ID() int64 {
	return int64(l.id)
}

// PongData sets the pong data that is used to respond with when a client sends
// a ping. It usually holds game specific data that is used to display in a
// server list.
func (l *Listener) PongData(data []byte) {
	pong := append([]byte(nil), data...)
	l.pongData.Store(&pong)
}

// Close closes the listener so that it may be cleaned up. It makes sure the
// goroutine handling incoming packets is able to be freed.
func (l *Listener) Close() error {
	var err error
	l.once.Do(func() {
		close(l.closed)
		err = l.conn.Close()
		l.conns.Range(func(_, value any) bool {
			value.(*Conn).closeLocal(ErrListenerClosed)
			return true
		})
	})
	return err
}

// listen continuously reads from the listener's UDP connection, until closed
// has a value in it.
func (l *Listener) listen() {
	defer close(l.incoming)
	buf := make([]byte, MaxPacketSize+64)
	for {
		n, addr, err := l.conn.ReadFrom(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			l.conf.ErrorLog.Error("read packet", "error", err)
			continue
		}
		data := append([]byte(nil), buf[:n]...)
		key := addr.String()
		if value, ok := l.conns.Load(key); ok {
			value.(*Conn).handleDatagram(data)
			continue
		}
		if l.conf.ExtraPacketLayer != nil {
			var ok bool
			data, ok = l.conf.ExtraPacketLayer.ProcessInboundPacket(addr, data)
			if !ok {
				continue
			}
		}
		if len(data) == 0 {
			continue
		}
		l.handlePing(data, addr)
	}
}

// handlePing handles an incoming ping packet from the address passed.
func (l *Listener) handlePing(data []byte, addr net.Addr) {
	p := protocol.Wrap(data)
	if !p.Verify() {
		l.conf.ErrorLog.Debug("invalid packet", "addr", addr.String(), "len", len(data), "first", data[0])
		return
	}
	l.conf.ErrorLog.Debug("ping packet", "addr", addr.String(), "len", len(data), "property", p.Property())
	switch p.Property() {
	case protocol.PropertyConnectRequest:
		req, err := protocol.ParseConnectRequest(p)
		if err != nil {
			l.conf.ErrorLog.Debug("invalid connect request", "error", err, "addr", addr.String())
			return
		}
		l.conf.ErrorLog.Debug("connect request", "addr", addr.String(), "data_len", len(req.Data), "key_match", matchesConnectionKey(req.Data, l.conf.Key))
		if len(l.conf.Key) > 0 && !matchesConnectionKey(req.Data, l.conf.Key) {
			reject := protocol.MakeDisconnect(req.ConnectionTime, req.ConnectionNumber, l.conf.Key)
			_ = l.writePacket(reject.Data, addr)
			return
		}
		conn := newConn(l.conn, addr, l.conf, l)
		conn.connectTime = req.ConnectionTime
		conn.connectData = append([]byte(nil), req.Data...)
		conn.connectionNumber = req.ConnectionNumber
		conn.remoteID = req.PeerID
		conn.localID = l.id
		conn.state.Store(uint32(ConnectionStateConnected))
		l.conns.Store(addr.String(), conn)
		accept := protocol.MakeConnectAccept(req.ConnectionTime, req.ConnectionNumber, l.id)
		_ = l.writePacket(accept.Data, addr)
		select {
		case l.incoming <- conn:
		case <-l.closed:
			conn.closeLocal(ErrListenerClosed)
		}
	case protocol.PropertyUnconnectedMessage:
		l.writePong(addr)
	default:
	}
}

// writePong replies to a ping with the listener's configured pong data.
func (l *Listener) writePong(addr net.Addr) {
	data := *l.pongData.Load()
	p := protocol.NewPacket(protocol.PropertyUnconnectedMessage, len(data))
	copy(p.Data[p.HeaderSize():], data)
	_ = l.writePacket(p.Data, addr)
}

// matchesConnectionKey checks if connection data matches the configured key.
func matchesConnectionKey(data []byte, key []byte) bool {
	if string(data) == string(key) {
		return true
	}
	if len(data) >= 2 {
		n := int(binary.LittleEndian.Uint16(data))
		if n > 0 && 2+n-1 <= len(data) && string(data[2:2+n-1]) == string(key) {
			return true
		}
		if n == 0 && len(key) == 0 {
			return true
		}
	}
	if len(data) < 4 {
		return false
	}
	n := int(binary.LittleEndian.Uint32(data))
	if n < 0 || 4+n > len(data) {
		return false
	}
	return string(data[4:4+n]) == string(key)
}

// writePacket writes a packet to the address passed through the configured
// packet layer.
func (l *Listener) writePacket(data []byte, addr net.Addr) error {
	if l.conf.ExtraPacketLayer != nil {
		var ok bool
		data, ok = l.conf.ExtraPacketLayer.ProcessOutboundPacket(addr, data)
		if !ok {
			return ErrInvalidPacket
		}
	}
	_, err := l.conn.WriteTo(data, addr)
	return err
}
