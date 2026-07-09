package litenetlib

import (
	"errors"
	"net"

	"github.com/HonLaderDev/go-litenetlib/internal/protocol"
)

// NatAddressType identifies whether a punch notification came from the
// internal or external endpoint advertised by the mediator.
type NatAddressType int

const (
	NatAddressInternal NatAddressType = iota
	NatAddressExternal
)

// NatPunchListener receives NAT introduction and punch callbacks.
type NatPunchListener interface {
	OnNatIntroductionRequest(local, remote *net.UDPAddr, token string)
	OnNatIntroductionSuccess(target *net.UDPAddr, typ NatAddressType, token string)
}

// NatPunchModule implements LiteNetLib-compatible NAT punch message plumbing.
type NatPunchModule struct {
	send     func([]byte, net.Addr) error
	listener NatPunchListener
}

const (
	NatMaxTokenLength = 256

	natIntroduceRequestTypeName  = "LiteNetLib.NatPunchModule+NatIntroduceRequestPacket"
	natIntroduceResponseTypeName = "LiteNetLib.NatPunchModule+NatIntroduceResponsePacket"
	natPunchTypeName             = "LiteNetLib.NatPunchModule+NatPunchPacket"
)

// NatIntroduceRequest asks a mediator to introduce this peer to another peer.
type NatIntroduceRequest struct {
	Internal IPEndPoint
	Token    string
}

// NatIntroduceResponse carries a peer's internal and external addresses.
type NatIntroduceResponse struct {
	Internal IPEndPoint
	External IPEndPoint
	Token    string
}

// NatPunch is sent to both introduced addresses to open the NAT mapping.
type NatPunch struct {
	Token      string
	IsExternal bool
}

// NewNatPunchModule creates a NAT punch module using send for packet output.
func NewNatPunchModule(send func([]byte, net.Addr) error) *NatPunchModule {
	return &NatPunchModule{send: send}
}

// Init installs the listener that receives NAT punch callbacks.
func (m *NatPunchModule) Init(listener NatPunchListener) {
	m.listener = listener
}

// SendNatMessage wraps payload in a LiteNetLib NAT message packet.
func (m *NatPunchModule) SendNatMessage(payload []byte, target net.Addr) error {
	if m == nil || m.send == nil {
		return errors.New("litenetlib: nat module has no sender")
	}
	p := protocol.NewPacket(protocol.PropertyNatMessage, len(payload))
	copy(p.Data[p.HeaderSize():], payload)
	return m.send(p.Data, target)
}

// SendNatIntroduceRequest sends an introduction request packet.
func (m *NatPunchModule) SendNatIntroduceRequest(packet NatIntroduceRequest, target net.Addr) error {
	return m.sendNatPacket(natIntroduceRequestTypeName, packet, target)
}

// SendNatIntroduceResponse sends an introduction response packet.
func (m *NatPunchModule) SendNatIntroduceResponse(packet NatIntroduceResponse, target net.Addr) error {
	return m.sendNatPacket(natIntroduceResponseTypeName, packet, target)
}

// SendNatPunch sends a punch packet.
func (m *NatPunchModule) SendNatPunch(packet NatPunch, target net.Addr) error {
	return m.sendNatPacket(natPunchTypeName, packet, target)
}

// NatIntroduce sends reciprocal introduction responses for host and client.
func (m *NatPunchModule) NatIntroduce(hostInternal, hostExternal, clientInternal, clientExternal *net.UDPAddr, token string) error {
	if err := m.SendNatIntroduceResponse(NatIntroduceResponse{
		Internal: endpointFromUDPAddr(hostInternal),
		External: endpointFromUDPAddr(hostExternal),
		Token:    token,
	}, clientExternal); err != nil {
		return err
	}
	return m.SendNatIntroduceResponse(NatIntroduceResponse{
		Internal: endpointFromUDPAddr(clientInternal),
		External: endpointFromUDPAddr(clientExternal),
		Token:    token,
	}, hostExternal)
}

// ProcessMessage decodes and handles a LiteNetLib NAT message.
func (m *NatPunchModule) ProcessMessage(data []byte, sender net.Addr) error {
	packet, err := DecodeNatMessage(data)
	if err != nil {
		return err
	}
	switch packet := packet.(type) {
	case NatIntroduceRequest:
		if m.listener != nil {
			m.listener.OnNatIntroductionRequest(packet.Internal.UDPAddr(), udpAddrFromAddr(sender), packet.Token)
		}
	case NatIntroduceResponse:
		if err := m.SendNatPunch(NatPunch{Token: packet.Token}, packet.Internal.UDPAddr()); err != nil {
			return err
		}
		if err := m.SendNatPunch(NatPunch{Token: packet.Token, IsExternal: true}, packet.External.UDPAddr()); err != nil {
			return err
		}
	case NatPunch:
		if m.listener != nil {
			typ := NatAddressInternal
			if packet.IsExternal {
				typ = NatAddressExternal
			}
			m.listener.OnNatIntroductionSuccess(udpAddrFromAddr(sender), typ, packet.Token)
		}
	default:
		return ErrUndefinedPacket
	}
	return nil
}

// EncodeNatIntroduceRequest serializes a LiteNetLib NAT introduce request.
func EncodeNatIntroduceRequest(packet NatIntroduceRequest) ([]byte, error) {
	return encodeNatPacket(natIntroduceRequestTypeName, packet)
}

// EncodeNatIntroduceResponse serializes a LiteNetLib NAT introduce response.
func EncodeNatIntroduceResponse(packet NatIntroduceResponse) ([]byte, error) {
	return encodeNatPacket(natIntroduceResponseTypeName, packet)
}

// EncodeNatPunch serializes a LiteNetLib NAT punch packet.
func EncodeNatPunch(packet NatPunch) ([]byte, error) {
	return encodeNatPacket(natPunchTypeName, packet)
}

// DecodeNatMessage decodes a LiteNetLib NAT message packet.
func DecodeNatMessage(data []byte) (any, error) {
	p := protocol.Wrap(data)
	if !p.Verify() || p.Property() != protocol.PropertyNatMessage {
		return nil, ErrInvalidPacket
	}
	r := NewDataReader(data[p.HeaderSize():])
	hash, err := r.ULong()
	if err != nil {
		return nil, err
	}
	serializer := NewNetSerializerMaxStringLength(NatMaxTokenLength)
	switch hash {
	case TypeHash(natIntroduceRequestTypeName):
		var packet NatIntroduceRequest
		if err := serializer.Deserialize(r, &packet); err != nil {
			return nil, err
		}
		return packet, nil
	case TypeHash(natIntroduceResponseTypeName):
		var packet NatIntroduceResponse
		if err := serializer.Deserialize(r, &packet); err != nil {
			return nil, err
		}
		return packet, nil
	case TypeHash(natPunchTypeName):
		var packet NatPunch
		if err := serializer.Deserialize(r, &packet); err != nil {
			return nil, err
		}
		return packet, nil
	default:
		return nil, ErrUndefinedPacket
	}
}

// NatPunchModule returns a module that sends packets through the listener.
func (l *Listener) NatPunchModule() *NatPunchModule {
	return NewNatPunchModule(l.writePacket)
}

// NatPunchModule returns a module that sends packets through the connection.
func (c *Conn) NatPunchModule() *NatPunchModule {
	return NewNatPunchModule(func(data []byte, _ net.Addr) error {
		return c.writeRaw(data)
	})
}

func (m *NatPunchModule) sendNatPacket(typeName string, packet any, target net.Addr) error {
	if m == nil || m.send == nil {
		return errors.New("litenetlib: nat module has no sender")
	}
	data, err := encodeNatPacket(typeName, packet)
	if err != nil {
		return err
	}
	return m.send(data, target)
}

func encodeNatPacket(typeName string, packet any) ([]byte, error) {
	w := NewDataWriter()
	w.PutByte(byte(protocol.PropertyNatMessage))
	processor := NewNetPacketProcessor()
	if err := processor.Write(w, typeName, packet); err != nil {
		return nil, err
	}
	return w.CopyBytes(), nil
}

// UDPAddr returns a copy of the endpoint as a net.UDPAddr.
func (e IPEndPoint) UDPAddr() *net.UDPAddr {
	return &net.UDPAddr{IP: append(net.IP(nil), e.IP...), Port: int(e.Port)}
}

func endpointFromUDPAddr(addr *net.UDPAddr) IPEndPoint {
	if addr == nil {
		return IPEndPoint{}
	}
	return IPEndPoint{IP: append(net.IP(nil), addr.IP...), Port: uint16(addr.Port)}
}

func udpAddrFromAddr(addr net.Addr) *net.UDPAddr {
	if udp, ok := addr.(*net.UDPAddr); ok {
		return &net.UDPAddr{IP: append(net.IP(nil), udp.IP...), Port: udp.Port, Zone: udp.Zone}
	}
	if addr == nil {
		return nil
	}
	udp, err := net.ResolveUDPAddr("udp", addr.String())
	if err != nil {
		return nil
	}
	return udp
}
