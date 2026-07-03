package protocol

import (
	"encoding/binary"
	"errors"
	"net"
)

const (
	HeaderSize                = 1
	ChanneledHeaderSize       = 4
	FragmentHeaderSize        = 6
	FragmentedHeaderTotalSize = ChanneledHeaderSize + FragmentHeaderSize
	ProtocolID                = 13
	MaxConnectionNumber       = 4
)

// Property is the five-bit LiteNetLib packet type stored in byte zero.
type Property byte

const (
	PropertyUnreliable Property = iota
	PropertyChanneled
	PropertyReliableMerged
	PropertyAck
	PropertyPing
	PropertyPong
	PropertyConnectRequest
	PropertyConnectAccept
	PropertyDisconnect
	PropertyUnconnectedMessage
	PropertyMTUCheck
	PropertyMTUOK
	PropertyBroadcast
	PropertyMerged
	PropertyShutdownOK
	PropertyPeerNotFound
	PropertyInvalidProtocol
	PropertyNatMessage
	PropertyEmpty
	PropertyTotal
)

// Packet wraps a raw LiteNetLib datagram and its active size.
type Packet struct {
	Data []byte
	Size int
}

// NewPacket allocates a packet with the correct header for property.
func NewPacket(property Property, payloadSize int) Packet {
	size := HeaderSizeFor(property) + payloadSize
	p := Packet{Data: make([]byte, size), Size: size}
	p.SetProperty(property)
	return p
}

// Wrap views data as a packet without copying it.
func Wrap(data []byte) Packet {
	return Packet{Data: data, Size: len(data)}
}

// HeaderSizeFor returns the protocol header size for property.
func HeaderSizeFor(property Property) int {
	switch property {
	case PropertyChanneled, PropertyAck, PropertyReliableMerged:
		return ChanneledHeaderSize
	case PropertyPing:
		return HeaderSize + 2
	case PropertyConnectRequest:
		return ConnectRequestHeaderSize
	case PropertyConnectAccept:
		return ConnectAcceptSize
	case PropertyDisconnect:
		return HeaderSize + 8
	case PropertyPong:
		return HeaderSize + 10
	default:
		return HeaderSize
	}
}

// Property returns the packet type.
func (p Packet) Property() Property {
	return Property(p.Data[0] & 0x1f)
}

// SetProperty writes the packet type while preserving flags.
func (p Packet) SetProperty(property Property) {
	p.Data[0] = (p.Data[0] & 0xe0) | byte(property)
}

// ConnectionNumber returns the two-bit LiteNetLib connection number.
func (p Packet) ConnectionNumber() byte {
	return (p.Data[0] & 0x60) >> 5
}

// SetConnectionNumber writes the two-bit LiteNetLib connection number.
func (p Packet) SetConnectionNumber(n byte) {
	p.Data[0] = (p.Data[0] & 0x9f) | (n << 5)
}

// IsFragmented reports whether the fragmented flag is set.
func (p Packet) IsFragmented() bool {
	return p.Data[0]&0x80 != 0
}

// MarkFragmented sets the fragmented flag.
func (p Packet) MarkFragmented() {
	p.Data[0] |= 0x80
}

// Sequence returns the channel sequence number.
func (p Packet) Sequence() uint16 {
	return binary.LittleEndian.Uint16(p.Data[1:])
}

// SetSequence writes the channel sequence number.
func (p Packet) SetSequence(seq uint16) {
	binary.LittleEndian.PutUint16(p.Data[1:], seq)
}

// ChannelID returns the packed LiteNetLib channel id.
func (p Packet) ChannelID() byte {
	return p.Data[3]
}

// SetChannelID writes the packed LiteNetLib channel id.
func (p Packet) SetChannelID(id byte) {
	p.Data[3] = id
}

// FragmentID returns the packet fragment id.
func (p Packet) FragmentID() uint16 {
	return binary.LittleEndian.Uint16(p.Data[4:])
}

// SetFragmentID writes the packet fragment id.
func (p Packet) SetFragmentID(id uint16) {
	binary.LittleEndian.PutUint16(p.Data[4:], id)
}

// FragmentPart returns this packet's fragment index.
func (p Packet) FragmentPart() uint16 {
	return binary.LittleEndian.Uint16(p.Data[6:])
}

// SetFragmentPart writes this packet's fragment index.
func (p Packet) SetFragmentPart(part uint16) {
	binary.LittleEndian.PutUint16(p.Data[6:], part)
}

// FragmentsTotal returns the total fragment count.
func (p Packet) FragmentsTotal() uint16 {
	return binary.LittleEndian.Uint16(p.Data[8:])
}

// SetFragmentsTotal writes the total fragment count.
func (p Packet) SetFragmentsTotal(total uint16) {
	binary.LittleEndian.PutUint16(p.Data[8:], total)
}

// HeaderSize returns this packet's header size.
func (p Packet) HeaderSize() int {
	return HeaderSizeFor(p.Property())
}

// Verify checks that the packet header and size are internally valid.
func (p Packet) Verify() bool {
	if p.Size == 0 || len(p.Data) < p.Size {
		return false
	}
	property := p.Property()
	if property >= PropertyTotal {
		return false
	}
	headerSize := HeaderSizeFor(property)
	return p.Size >= headerSize && (!p.IsFragmented() || p.Size >= headerSize+FragmentHeaderSize)
}

// Payload returns the packet payload slice.
func Payload(p Packet) []byte {
	return p.Data[p.HeaderSize():p.Size]
}

const ConnectRequestHeaderSize = 18
const ConnectAcceptSize = 15

// ConnectRequest is the parsed LiteNetLib connect request packet.
type ConnectRequest struct {
	ConnectionTime   int64
	ConnectionNumber byte
	PeerID           int32
	TargetAddress    []byte
	Data             []byte
}

// MakeConnectRequest builds a LiteNetLib connect request packet.
func MakeConnectRequest(connectData []byte, addr net.Addr, connectTime int64, localID int32) (Packet, error) {
	addressBytes, err := EncodeSocketAddress(addr)
	if err != nil {
		return Packet{}, err
	}
	p := NewPacket(PropertyConnectRequest, len(connectData)+len(addressBytes))
	binary.LittleEndian.PutUint32(p.Data[1:], ProtocolID)
	binary.LittleEndian.PutUint64(p.Data[5:], uint64(connectTime))
	binary.LittleEndian.PutUint32(p.Data[13:], uint32(localID))
	p.Data[ConnectRequestHeaderSize-1] = byte(len(addressBytes))
	copy(p.Data[ConnectRequestHeaderSize:], addressBytes)
	copy(p.Data[ConnectRequestHeaderSize+len(addressBytes):], connectData)
	return p, nil
}

// ParseConnectRequest parses a LiteNetLib connect request packet.
func ParseConnectRequest(p Packet) (ConnectRequest, error) {
	if !p.Verify() || p.Property() != PropertyConnectRequest {
		return ConnectRequest{}, errors.New("invalid connect request")
	}
	if p.ConnectionNumber() >= MaxConnectionNumber {
		return ConnectRequest{}, errors.New("invalid connection number")
	}
	if binary.LittleEndian.Uint32(p.Data[1:]) != ProtocolID {
		return ConnectRequest{}, errors.New("invalid protocol id")
	}
	addrSize := int(p.Data[ConnectRequestHeaderSize-1])
	if addrSize != 16 && addrSize != 28 {
		return ConnectRequest{}, errors.New("invalid socket address size")
	}
	if p.Size < ConnectRequestHeaderSize+addrSize {
		return ConnectRequest{}, errors.New("truncated connect request")
	}
	target := append([]byte(nil), p.Data[ConnectRequestHeaderSize:ConnectRequestHeaderSize+addrSize]...)
	data := append([]byte(nil), p.Data[ConnectRequestHeaderSize+addrSize:p.Size]...)
	return ConnectRequest{
		ConnectionTime:   int64(binary.LittleEndian.Uint64(p.Data[5:])),
		ConnectionNumber: p.ConnectionNumber(),
		PeerID:           int32(binary.LittleEndian.Uint32(p.Data[13:])),
		TargetAddress:    target,
		Data:             data,
	}, nil
}

// ConnectAccept is the parsed LiteNetLib connect accept packet.
type ConnectAccept struct {
	ConnectionTime    int64
	ConnectionNumber  byte
	PeerID            int32
	PeerNetworkChange bool
}

// MakeConnectAccept builds a LiteNetLib connect accept packet.
func MakeConnectAccept(connectTime int64, connectNumber byte, localPeerID int32) Packet {
	p := NewPacket(PropertyConnectAccept, 0)
	binary.LittleEndian.PutUint64(p.Data[1:], uint64(connectTime))
	p.Data[9] = connectNumber
	binary.LittleEndian.PutUint32(p.Data[11:], uint32(localPeerID))
	return p
}

// MakePeerNotFoundNetworkChanged builds a LiteNetLib network-changed recovery packet.
func MakePeerNotFoundNetworkChanged(connectTime int64, connectNumber byte, remotePeerID int32) Packet {
	p := NewPacket(PropertyPeerNotFound, 14)
	binary.LittleEndian.PutUint64(p.Data[1:], uint64(connectTime))
	p.Data[9] = connectNumber
	p.Data[10] = 1
	binary.LittleEndian.PutUint32(p.Data[11:], uint32(remotePeerID))
	return p
}

// ParseConnectAccept parses a LiteNetLib connect accept packet.
func ParseConnectAccept(p Packet) (ConnectAccept, error) {
	if !p.Verify() || p.Size != ConnectAcceptSize {
		return ConnectAccept{}, errors.New("invalid connect accept")
	}
	if p.Property() != PropertyConnectAccept && p.Property() != PropertyPeerNotFound {
		return ConnectAccept{}, errors.New("unexpected connect accept property")
	}
	connectNumber := p.Data[9]
	if connectNumber >= MaxConnectionNumber {
		return ConnectAccept{}, errors.New("invalid connection number")
	}
	reused := p.Data[10]
	if reused > 1 {
		return ConnectAccept{}, errors.New("invalid reused flag")
	}
	peerID := int32(binary.LittleEndian.Uint32(p.Data[11:]))
	if peerID < 0 {
		return ConnectAccept{}, errors.New("invalid peer id")
	}
	return ConnectAccept{
		ConnectionTime:    int64(binary.LittleEndian.Uint64(p.Data[1:])),
		ConnectionNumber:  connectNumber,
		PeerID:            peerID,
		PeerNetworkChange: reused == 1,
	}, nil
}

// Disconnect is the parsed LiteNetLib disconnect packet.
type Disconnect struct {
	ConnectionTime   int64
	ConnectionNumber byte
	Data             []byte
}

// MakeDisconnect builds a LiteNetLib disconnect packet.
func MakeDisconnect(connectTime int64, connectionNumber byte, data []byte) Packet {
	p := NewPacket(PropertyDisconnect, len(data))
	p.SetConnectionNumber(connectionNumber)
	binary.LittleEndian.PutUint64(p.Data[1:], uint64(connectTime))
	copy(p.Data[HeaderSizeFor(PropertyDisconnect):], data)
	return p
}

// ParseDisconnect parses a LiteNetLib disconnect packet.
func ParseDisconnect(p Packet) (Disconnect, error) {
	if !p.Verify() || p.Property() != PropertyDisconnect {
		return Disconnect{}, errors.New("invalid disconnect")
	}
	if p.Size < HeaderSizeFor(PropertyDisconnect) {
		return Disconnect{}, errors.New("truncated disconnect")
	}
	if p.ConnectionNumber() >= MaxConnectionNumber {
		return Disconnect{}, errors.New("invalid connection number")
	}
	return Disconnect{
		ConnectionTime:   int64(binary.LittleEndian.Uint64(p.Data[1:])),
		ConnectionNumber: p.ConnectionNumber(),
		Data:             append([]byte(nil), p.Data[HeaderSizeFor(PropertyDisconnect):p.Size]...),
	}, nil
}
