package litenetlib

import "testing"

func TestCRC32CLayer(t *testing.T) {
	layer := NewCRC32CLayer()
	out, ok := layer.ProcessOutboundPacket(nil, []byte{1, 2, 3})
	if !ok {
		t.Fatal("outbound failed")
	}
	in, ok := layer.ProcessInboundPacket(nil, out)
	if !ok {
		t.Fatal("inbound failed")
	}
	if string(in) != string([]byte{1, 2, 3}) {
		t.Fatalf("bad data: %v", in)
	}
	out[len(out)-1] ^= 1
	if _, ok := layer.ProcessInboundPacket(nil, out); ok {
		t.Fatal("corrupt packet accepted")
	}
}

func TestXORLayer(t *testing.T) {
	layer := NewXORLayerString("key")
	out, ok := layer.ProcessOutboundPacket(nil, []byte("hello"))
	if !ok {
		t.Fatal("outbound failed")
	}
	in, ok := layer.ProcessInboundPacket(nil, out)
	if !ok {
		t.Fatal("inbound failed")
	}
	if string(in) != "hello" {
		t.Fatalf("bad data: %q", in)
	}
}
