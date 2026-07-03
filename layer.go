package litenetlib

import (
	"encoding/binary"
	"hash/crc32"
	"net"
)

// PacketLayer transforms raw LiteNetLib datagrams before send and after receive.
type PacketLayer interface {
	ExtraPacketSize() int
	ProcessInboundPacket(addr net.Addr, data []byte) ([]byte, bool)
	ProcessOutboundPacket(addr net.Addr, data []byte) ([]byte, bool)
}

// CRC32CLayer appends and validates a CRC32C checksum trailer.
type CRC32CLayer struct {
	table *crc32.Table
}

// NewCRC32CLayer returns a packet layer compatible with LiteNetLib CRC32C data.
func NewCRC32CLayer() *CRC32CLayer {
	return &CRC32CLayer{table: crc32.MakeTable(crc32.Castagnoli)}
}

// ExtraPacketSize returns the checksum trailer size in bytes.
func (l *CRC32CLayer) ExtraPacketSize() int {
	return 4
}

// ProcessInboundPacket validates and strips the checksum trailer.
func (l *CRC32CLayer) ProcessInboundPacket(_ net.Addr, data []byte) ([]byte, bool) {
	if len(data) < HeaderSize+4 {
		return nil, false
	}
	checksumAt := len(data) - 4
	got := binary.LittleEndian.Uint32(data[checksumAt:])
	if crc32.Checksum(data[:checksumAt], l.table) != got {
		return nil, false
	}
	return data[:checksumAt], true
}

// ProcessOutboundPacket appends a checksum trailer.
func (l *CRC32CLayer) ProcessOutboundPacket(_ net.Addr, data []byte) ([]byte, bool) {
	out := make([]byte, len(data)+4)
	copy(out, data)
	binary.LittleEndian.PutUint32(out[len(data):], crc32.Checksum(data, l.table))
	return out, true
}

// XORLayer applies LiteNetLib's simple repeating-key XOR transform.
type XORLayer struct {
	key []byte
}

// NewXORLayer returns an XOR packet layer using key.
func NewXORLayer(key []byte) *XORLayer {
	return &XORLayer{key: append([]byte(nil), key...)}
}

// NewXORLayerString returns an XOR packet layer using key as bytes.
func NewXORLayerString(key string) *XORLayer {
	return NewXORLayer([]byte(key))
}

// ExtraPacketSize returns the transform overhead in bytes.
func (l *XORLayer) ExtraPacketSize() int {
	return 0
}

// ProcessInboundPacket applies the XOR transform to inbound data.
func (l *XORLayer) ProcessInboundPacket(_ net.Addr, data []byte) ([]byte, bool) {
	return l.xor(data), true
}

// ProcessOutboundPacket applies the XOR transform to outbound data.
func (l *XORLayer) ProcessOutboundPacket(_ net.Addr, data []byte) ([]byte, bool) {
	return l.xor(data), true
}

func (l *XORLayer) xor(data []byte) []byte {
	if len(l.key) == 0 {
		return data
	}
	out := make([]byte, len(data))
	for i := range data {
		out[i] = data[i] ^ l.key[i%len(l.key)]
	}
	return out
}
