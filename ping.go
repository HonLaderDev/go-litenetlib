package litenetlib

import (
	"context"

	"github.com/HonLaderDev/go-litenetlib/internal/protocol"
)

func (d Dialer) pingContext(ctx context.Context, address string, data []byte) ([]byte, error) {
	d = d.normalize()
	conn, err := d.dial(ctx, address)
	if err != nil {
		return nil, d.error("ping", err)
	}
	defer conn.Close()

	p := protocol.NewPacket(protocol.PropertyUnconnectedMessage, len(data))
	copy(p.Data[p.HeaderSize():], data)
	if d.ExtraPacketLayer != nil {
		var ok bool
		p.Data, ok = d.ExtraPacketLayer.ProcessOutboundPacket(conn.RemoteAddr(), p.Data)
		if !ok {
			return nil, ErrInvalidPacket
		}
	}
	if _, err := conn.Write(p.Data); err != nil {
		return nil, d.error("ping", err)
	}

	buf := make([]byte, MaxPacketSize+64)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			if ctx.Err() != nil {
				err = ctx.Err()
			}
			return nil, d.error("ping", err)
		}
		packetData := append([]byte(nil), buf[:n]...)
		if d.ExtraPacketLayer != nil {
			var ok bool
			packetData, ok = d.ExtraPacketLayer.ProcessInboundPacket(conn.RemoteAddr(), packetData)
			if !ok {
				continue
			}
		}
		p := protocol.Wrap(packetData)
		if !p.Verify() || p.Property() != protocol.PropertyUnconnectedMessage {
			continue
		}
		return append([]byte(nil), p.Data[p.HeaderSize():p.Size]...), nil
	}
}
