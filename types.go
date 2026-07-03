package litenetlib

import (
	"errors"
	"net"
	"time"
)

const (
	// DefaultWindowSize is the LiteNetLib reliable receive/send window size.
	DefaultWindowSize = 64
	SocketBufferSize  = 1024 * 1024
	SocketTTL         = 255

	// HeaderSize is the minimum LiteNetLib packet header size.
	HeaderSize                = 1
	ChanneledHeaderSize       = 4
	FragmentHeaderSize        = 6
	FragmentedHeaderTotalSize = ChanneledHeaderSize + FragmentHeaderSize
	MaxSequence               = 32768
	HalfMaxSequence           = MaxSequence / 2

	ProtocolID          = 13
	MaxConnectionNumber = 4
	MaxTokenLength      = 256
)

// PossibleMTU mirrors LiteNetLib's candidate MTU sizes after UDP/IP overhead.
var PossibleMTU = []int{
	1024,
	1232 - 68,
	1460 - 68,
	1472 - 68,
	1492 - 68,
	1500 - 68,
}

var (
	InitialMTU            = PossibleMTU[0]
	MaxPacketSize         = PossibleMTU[len(PossibleMTU)-1]
	MaxUnreliableDataSize = MaxPacketSize - HeaderSize
)

// DeliveryMethod selects the LiteNetLib reliability and ordering mode.
type DeliveryMethod byte

const (
	// ReliableUnordered resends lost packets but may deliver them out of order.
	ReliableUnordered DeliveryMethod = 0
	// Sequenced delivers only newer packets and does not resend losses.
	Sequenced DeliveryMethod = 1
	// ReliableOrdered resends losses and delivers packets in sequence order.
	ReliableOrdered DeliveryMethod = 2
	// ReliableSequenced resends the latest packet and drops older arrivals.
	ReliableSequenced DeliveryMethod = 3
	// Unreliable sends a single datagram with no channel sequencing.
	Unreliable DeliveryMethod = 4
)

func (m DeliveryMethod) reliable() bool {
	return m == ReliableUnordered || m == ReliableOrdered || m == ReliableSequenced
}

func (m DeliveryMethod) channeled() bool {
	return m != Unreliable
}

// ConnectionState describes the LiteNetLib connection lifecycle.
type ConnectionState byte

const (
	ConnectionStateOutgoing  ConnectionState = 1 << 1
	ConnectionStateConnected ConnectionState = 1 << 2
	ConnectionStateShutdown  ConnectionState = 1 << 3
	ConnectionStateClosed    ConnectionState = 1 << 4
)

// DisconnectReason is the LiteNetLib-compatible reason recorded at shutdown.
type DisconnectReason int

const (
	DisconnectReasonConnectionFailed DisconnectReason = iota
	DisconnectReasonTimeout
	DisconnectReasonHostUnreachable
	DisconnectReasonNetworkUnreachable
	DisconnectReasonRemoteConnectionClose
	DisconnectReasonDisconnectPeerCalled
	DisconnectReasonConnectionRejected
	DisconnectReasonInvalidProtocol
	DisconnectReasonUnknownHost
	DisconnectReasonReconnect
	DisconnectReasonPeerToPeerConnection
	DisconnectReasonPeerNotFound
)

// DisconnectInfo contains the last remote or local disconnect details.
type DisconnectInfo struct {
	Reason DisconnectReason
	Data   []byte
	Err    error
}

// PacketEvent is an application payload plus LiteNetLib delivery metadata.
type PacketEvent struct {
	Data           []byte
	DeliveryMethod DeliveryMethod
	Channel        byte
	RemoteAddr     net.Addr
}

// DeliveryEvent reports successful local delivery of a reliable packet group.
type DeliveryEvent struct {
	UserData any
}

// Statistics tracks basic per-connection traffic counters.
type Statistics struct {
	PacketsSent     uint64
	PacketsReceived uint64
	BytesSent       uint64
	BytesReceived   uint64
	PacketLoss      uint64
}

var (
	ErrListenerClosed     = errors.New("litenetlib: listener closed")
	ErrConnClosed         = errors.New("litenetlib: connection closed")
	ErrBufferTooSmall     = errors.New("litenetlib: buffer too small")
	ErrTooBigPacket       = errors.New("litenetlib: packet too large")
	ErrInvalidPacket      = errors.New("litenetlib: invalid packet")
	ErrInvalidProtocol    = errors.New("litenetlib: invalid protocol")
	ErrConnectionRejected = errors.New("litenetlib: connection rejected")
	ErrPeerNotFound       = errors.New("litenetlib: peer not found")
	ErrNotSupported       = errors.New("litenetlib: operation not supported")
)

func nowTicks() int64 {
	return time.Now().UTC().UnixNano()/100 + 621355968000000000
}
