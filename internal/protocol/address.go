package protocol

import (
	"encoding/binary"
	"errors"
	"net"
)

// EncodeSocketAddress encodes a UDP address in LiteNetLib socket-address form.
func EncodeSocketAddress(addr net.Addr) ([]byte, error) {
	udp, ok := addr.(*net.UDPAddr)
	if !ok {
		return nil, errors.New("address is not UDP")
	}
	if ip4 := udp.IP.To4(); ip4 != nil {
		b := make([]byte, 16)
		b[0] = 2
		binary.BigEndian.PutUint16(b[2:], uint16(udp.Port))
		copy(b[4:], ip4)
		return b, nil
	}
	ip16 := udp.IP.To16()
	if ip16 == nil {
		return nil, errors.New("invalid IP address")
	}
	b := make([]byte, 28)
	b[0] = 23
	binary.BigEndian.PutUint16(b[2:], uint16(udp.Port))
	copy(b[8:], ip16)
	return b, nil
}

// DecodeSocketAddress decodes a LiteNetLib socket-address payload.
func DecodeSocketAddress(b []byte) (*net.UDPAddr, error) {
	switch len(b) {
	case 16:
		return &net.UDPAddr{
			IP:   net.IPv4(b[4], b[5], b[6], b[7]),
			Port: int(binary.BigEndian.Uint16(b[2:])),
		}, nil
	case 28:
		ip := make(net.IP, net.IPv6len)
		copy(ip, b[8:24])
		return &net.UDPAddr{
			IP:   ip,
			Port: int(binary.BigEndian.Uint16(b[2:])),
			Zone: "",
		}, nil
	default:
		return nil, errors.New("invalid socket address size")
	}
}
