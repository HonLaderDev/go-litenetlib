package protocol

import (
	"net"
	"testing"
)

func TestPacketHeaderLayout(t *testing.T) {
	p := NewPacket(PropertyChanneled, FragmentHeaderSize+3)
	p.SetConnectionNumber(2)
	p.SetSequence(0x1234)
	p.SetChannelID(7)
	p.MarkFragmented()
	p.SetFragmentID(10)
	p.SetFragmentPart(1)
	p.SetFragmentsTotal(3)

	if p.Property() != PropertyChanneled {
		t.Fatalf("property = %v", p.Property())
	}
	if p.ConnectionNumber() != 2 {
		t.Fatalf("connection number = %v", p.ConnectionNumber())
	}
	if p.Sequence() != 0x1234 {
		t.Fatalf("sequence = %x", p.Sequence())
	}
	if !p.IsFragmented() || p.FragmentID() != 10 || p.FragmentPart() != 1 || p.FragmentsTotal() != 3 {
		t.Fatalf("bad fragment fields")
	}
	if !p.Verify() {
		t.Fatalf("packet did not verify")
	}
}

func TestConnectRequestRoundTrip(t *testing.T) {
	addr := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 19132}
	p, err := MakeConnectRequest([]byte("key"), addr, 123, 45)
	if err != nil {
		t.Fatal(err)
	}
	req, err := ParseConnectRequest(p)
	if err != nil {
		t.Fatal(err)
	}
	if req.ConnectionTime != 123 || req.PeerID != 45 || string(req.Data) != "key" {
		t.Fatalf("bad request: %+v", req)
	}
	decoded, err := DecodeSocketAddress(req.TargetAddress)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Port != addr.Port || !decoded.IP.Equal(addr.IP) {
		t.Fatalf("decoded addr = %v", decoded)
	}
}

func TestConnectAcceptRoundTrip(t *testing.T) {
	p := MakeConnectAccept(100, 2, 99)
	accept, err := ParseConnectAccept(p)
	if err != nil {
		t.Fatal(err)
	}
	if accept.ConnectionTime != 100 || accept.ConnectionNumber != 2 || accept.PeerID != 99 {
		t.Fatalf("bad accept: %+v", accept)
	}
}

func TestDisconnectRoundTrip(t *testing.T) {
	p := MakeDisconnect(100, 2, []byte("bye"))
	disconnect, err := ParseDisconnect(p)
	if err != nil {
		t.Fatal(err)
	}
	if disconnect.ConnectionTime != 100 || disconnect.ConnectionNumber != 2 || string(disconnect.Data) != "bye" {
		t.Fatalf("bad disconnect: %+v", disconnect)
	}
}
