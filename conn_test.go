package litenetlib

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/RedLaderDev/go-litenetlib/internal/protocol"
)

func TestDialListenReadWrite(t *testing.T) {
	listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	accepted := make(chan *Conn, 1)
	go func() {
		rawConn, err := listener.Accept()
		if err != nil {
			return
		}
		conn := rawConn.(*Conn)
		accepted <- conn
	}()

	client, err := Dial(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	var server *Conn
	select {
	case server = <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("accept timed out")
	}
	defer server.Close()

	if _, err := client.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 16)
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := server.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	if string(buf[:n]) != "hello" {
		t.Fatalf("server read %q", buf[:n])
	}

	if _, err := server.WriteDelivery([]byte("world"), Unreliable, 0); err != nil {
		t.Fatal(err)
	}
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err = client.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	if string(buf[:n]) != "world" {
		t.Fatalf("client read %q", buf[:n])
	}
}

func TestReadRejectsShortBuffer(t *testing.T) {
	listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	accepted := make(chan *Conn, 1)
	go func() {
		rawConn, err := listener.Accept()
		if err != nil {
			return
		}
		accepted <- rawConn.(*Conn)
	}()

	client, err := Dial(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	server := <-accepted
	defer server.Close()

	payload := []byte("split-payload")
	if _, err := client.Write(payload); err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 5)
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err = server.Read(buf)
	if !errors.Is(err, ErrBufferTooSmall) {
		t.Fatalf("read err = %v, want %v", err, ErrBufferTooSmall)
	}
}

func TestReadConsumesOnePacketAtATime(t *testing.T) {
	client, server := testConnPair(t)
	defer client.Close()
	defer server.Close()

	if _, err := client.Write([]byte("one")); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Write([]byte("two")); err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 16)
	for _, want := range []string{"one", "two"} {
		_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, err := server.Read(buf)
		if err != nil {
			t.Fatal(err)
		}
		if string(buf[:n]) != want {
			t.Fatalf("read = %q want %q", buf[:n], want)
		}
	}
}

func TestReadConsumesOneReliableMergedPayloadAtATime(t *testing.T) {
	client, server := testConnPair(t)
	defer client.Close()
	defer server.Close()

	if _, err := client.WriteMerged([][]byte{[]byte("one"), []byte("two")}, ReliableOrdered, 0); err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 16)
	for _, want := range []string{"one", "two"} {
		_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, err := server.Read(buf)
		if err != nil {
			t.Fatal(err)
		}
		if string(buf[:n]) != want {
			t.Fatalf("read = %q want %q", buf[:n], want)
		}
	}
}

func TestDialerUsesConfiguredKey(t *testing.T) {
	listener, err := ListenConfig{Key: []byte("expected")}.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	accepted := make(chan *Conn, 1)
	go func() {
		rawConn, err := listener.Accept()
		if err == nil {
			conn := rawConn.(*Conn)
			accepted <- conn
		}
	}()

	client, err := Dialer{Key: []byte("expected"), Timeout: 2 * time.Second}.Dial(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	select {
	case server := <-accepted:
		defer server.Close()
	case <-time.After(2 * time.Second):
		t.Fatal("accept timed out")
	}
}

func TestListenerID(t *testing.T) {
	listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	if listener.ID() == 0 {
		t.Fatal("listener ID is zero")
	}
}

func TestFragmentedReliableWrite(t *testing.T) {
	listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	accepted := make(chan *Conn, 1)
	go func() {
		rawConn, err := listener.Accept()
		if err == nil {
			conn := rawConn.(*Conn)
			accepted <- conn
		}
	}()
	client, err := Dial(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server := <-accepted
	defer server.Close()

	payload := bytes.Repeat([]byte{9}, MaxPacketSize*2)
	if _, err := client.WriteDelivery(payload, ReliableOrdered, 0); err != nil {
		t.Fatal(err)
	}
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	got, err := server.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Data, payload) {
		t.Fatalf("payload mismatch: got %d want %d", len(got.Data), len(payload))
	}
}

func TestSplitPayloadUsesInitialMTU(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)

	payload := bytes.Repeat([]byte{1}, InitialMTU*2)
	fragments, err := c.splitPayload(payload, ReliableOrdered)
	if err != nil {
		t.Fatal(err)
	}
	if len(fragments) < 3 {
		t.Fatalf("fragments = %d, want split by initial MTU", len(fragments))
	}
	maxFragment := InitialMTU - FragmentedHeaderTotalSize
	for i, fragment := range fragments {
		if len(fragment) > maxFragment {
			t.Fatalf("fragment %d size = %d, want <= %d", i, len(fragment), maxFragment)
		}
	}
}

func TestUnreliableTooLarge(t *testing.T) {
	c := &Conn{}
	if _, err := c.WriteDelivery(make([]byte, MaxPacketSize), Unreliable, 0); err == nil {
		t.Fatal("expected too large error")
	}
}

func TestDialConnectionRejected(t *testing.T) {
	listener, err := ListenConfig{Key: []byte("expected")}.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	_, err = Dialer{Key: []byte("wrong"), Timeout: 2 * time.Second}.Dial(listener.Addr().String())
	if !errors.Is(err, ErrConnectionRejected) {
		t.Fatalf("err = %v, want %v", err, ErrConnectionRejected)
	}
}

func TestDialPeerNotFound(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()

	go func() {
		buf := make([]byte, MaxPacketSize)
		n, addr, err := pc.ReadFrom(buf)
		if err != nil {
			return
		}
		p := protocol.Wrap(buf[:n])
		if !p.Verify() || p.Property() != protocol.PropertyConnectRequest {
			return
		}
		reply := protocol.NewPacket(protocol.PropertyPeerNotFound, 0)
		_, _ = pc.WriteTo(reply.Data, addr)
	}()

	_, err = Dialer{Timeout: 2 * time.Second}.Dial(pc.LocalAddr().String())
	if !errors.Is(err, ErrPeerNotFound) {
		t.Fatalf("err = %v, want %v", err, ErrPeerNotFound)
	}
}

func TestConnectedPeerNotFoundRequestsNetworkChanged(t *testing.T) {
	owner := newCaptureOwner()
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, owner)
	defer c.closeLocal(ErrConnClosed)
	c.connectTime = 1234
	c.connectionNumber = 2
	c.remoteID = 42
	c.state.Store(uint32(ConnectionStateConnected))

	c.handlePacket(protocol.NewPacket(protocol.PropertyPeerNotFound, 0))

	select {
	case raw := <-owner.packets:
		p := protocol.Wrap(raw)
		if !p.Verify() || p.Property() != protocol.PropertyPeerNotFound {
			t.Fatalf("packet = %x want peer-not-found network-changed", raw)
		}
		accept, err := protocol.ParseConnectAccept(p)
		if err != nil {
			t.Fatal(err)
		}
		if accept.ConnectionTime != 1234 || accept.ConnectionNumber != 2 || accept.PeerID != 42 || !accept.PeerNetworkChange {
			t.Fatalf("network changed = %+v", accept)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("network-changed response timed out")
	}

	if c.State() != ConnectionStateConnected {
		t.Fatalf("state = %v want connected", c.State())
	}
}

func TestFlushPingSendsConnectedPing(t *testing.T) {
	owner := newCaptureOwner()
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, owner)
	defer c.closeLocal(ErrConnClosed)
	c.connectionNumber = 2
	c.state.Store(uint32(ConnectionStateConnected))

	c.flushPing()

	select {
	case raw := <-owner.packets:
		p := protocol.Wrap(raw)
		if !p.Verify() || p.Property() != protocol.PropertyPing {
			t.Fatalf("packet = %x want ping", raw)
		}
		if p.ConnectionNumber() != 2 {
			t.Fatalf("connection number = %d want 2", p.ConnectionNumber())
		}
		if p.Sequence() != 1 {
			t.Fatalf("ping sequence = %d want 1", p.Sequence())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ping timed out")
	}

	c.flushPing()
	select {
	case raw := <-owner.packets:
		t.Fatalf("unexpected immediate ping: %x", raw)
	default:
	}
}

func TestHandlePingSendsPong(t *testing.T) {
	owner := newCaptureOwner()
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, owner)
	defer c.closeLocal(ErrConnClosed)
	c.connectionNumber = 3

	ping := protocol.NewPacket(protocol.PropertyPing, 0)
	ping.SetConnectionNumber(3)
	ping.SetSequence(7)
	c.handlePacket(ping)

	select {
	case raw := <-owner.packets:
		pong := protocol.Wrap(raw)
		if !pong.Verify() || pong.Property() != protocol.PropertyPong {
			t.Fatalf("packet = %x want pong", raw)
		}
		if pong.ConnectionNumber() != 3 {
			t.Fatalf("connection number = %d want 3", pong.ConnectionNumber())
		}
		if pong.Sequence() != 7 {
			t.Fatalf("pong sequence = %d want 7", pong.Sequence())
		}
		if binary.LittleEndian.Uint64(pong.Data[3:]) == 0 {
			t.Fatal("pong timestamp is zero")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pong timed out")
	}
}

func TestAckUsesConnectionNumber(t *testing.T) {
	owner := newCaptureOwner()
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, owner)
	defer c.closeLocal(ErrConnClosed)
	c.connectionNumber = 2

	p := c.makeDataPacket([]byte("acked"), ReliableOrdered, 0, false)
	p.SetSequence(0)
	c.handleDataPacket(p)

	select {
	case raw := <-owner.packets:
		ack := protocol.Wrap(raw)
		if !ack.Verify() || ack.Property() != protocol.PropertyAck {
			t.Fatalf("packet = %x want ack", raw)
		}
		if ack.ConnectionNumber() != 2 {
			t.Fatalf("connection number = %d want 2", ack.ConnectionNumber())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ack timed out")
	}
}

func TestReliableAckClearsPending(t *testing.T) {
	client, server := testConnPair(t)
	defer client.Close()
	defer server.Close()

	if _, err := client.WriteDelivery([]byte("acked"), ReliableOrdered, 2); err != nil {
		t.Fatal(err)
	}
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	p, err := server.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if p.Channel != 2 || p.DeliveryMethod != ReliableOrdered {
		t.Fatalf("bad metadata: channel=%d method=%d", p.Channel, p.DeliveryMethod)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := client.getChannelState(2*4+byte(ReliableOrdered), ReliableOrdered)
		st.mu.Lock()
		pending := len(st.pending)
		st.mu.Unlock()
		if pending == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("pending reliable packet was not acked")
}

func TestReliableOrderedResendsDroppedPacket(t *testing.T) {
	client, server, link := testMemoryConnPair(t)
	link.dropClientToServer(1)
	defer client.Close()
	defer server.Close()

	if _, err := client.WriteDelivery([]byte("resend"), ReliableOrdered, 0); err != nil {
		t.Fatal(err)
	}
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	p, err := server.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if string(p.Data) != "resend" || p.DeliveryMethod != ReliableOrdered || p.Channel != 0 {
		t.Fatalf("bad packet: %+v", p)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := client.getChannelState(byte(ReliableOrdered), ReliableOrdered)
		st.mu.Lock()
		pending := len(st.pending)
		st.mu.Unlock()
		if pending == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("resent reliable packet was not acked")
}

func TestReliableOrderedHoldsOutOfOrderPacket(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)

	first := c.makeDataPacket([]byte("first"), ReliableOrdered, 0, false)
	first.SetSequence(0)
	second := c.makeDataPacket([]byte("second"), ReliableOrdered, 0, false)
	second.SetSequence(1)

	c.handleDataPacket(second)
	select {
	case p := <-c.readCh:
		t.Fatalf("out-of-order packet delivered early: %q", p.Data)
	default:
	}

	c.handleDataPacket(first)
	for _, want := range []string{"first", "second"} {
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		got, err := c.ReadPacketEvent()
		if err != nil {
			t.Fatal(err)
		}
		if string(got.Data) != want {
			t.Fatalf("packet = %q want %q", got.Data, want)
		}
	}
}

func TestReliableOrderedRecoversFromLinkReorder(t *testing.T) {
	client, server, link := testMemoryConnPair(t)
	defer client.Close()
	defer server.Close()
	link.reorderNextClientToServer(1)

	if _, err := client.WriteDelivery([]byte("one"), ReliableOrdered, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := client.WriteDelivery([]byte("two"), ReliableOrdered, 0); err != nil {
		t.Fatal(err)
	}

	for _, want := range []string{"one", "two"} {
		_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
		got, err := server.ReadPacketEvent()
		if err != nil {
			t.Fatal(err)
		}
		if string(got.Data) != want || got.DeliveryMethod != ReliableOrdered {
			t.Fatalf("packet = %+v want %q reliable ordered", got, want)
		}
	}
}

func TestReliableUnorderedSuppressesLinkDuplicate(t *testing.T) {
	client, server, link := testMemoryConnPair(t)
	defer client.Close()
	defer server.Close()
	link.duplicateNextClientToServer(1)

	if _, err := client.WriteDelivery([]byte("once"), ReliableUnordered, 0); err != nil {
		t.Fatal(err)
	}
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	got, err := server.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Data) != "once" || got.DeliveryMethod != ReliableUnordered {
		t.Fatalf("packet = %+v want once reliable unordered", got)
	}
	select {
	case p := <-server.readCh:
		t.Fatalf("duplicate delivered: %+v", p)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestReliableOrderedRecoversFromDeterministicLossReorderDuplicate(t *testing.T) {
	client, server, link := testMemoryConnPair(t)
	defer client.Close()
	defer server.Close()
	link.dropClientToServer(6)
	link.reorderNextClientToServer(5)
	link.duplicateNextClientToServer(5)

	const count = DefaultWindowSize - 8
	for i := range count {
		if _, err := client.WriteDelivery([]byte{byte(i)}, ReliableOrdered, 0); err != nil {
			t.Fatal(err)
		}
	}
	for i := range count {
		_ = server.SetReadDeadline(time.Now().Add(5 * time.Second))
		got, err := server.ReadPacketEvent()
		if err != nil {
			t.Fatalf("packet %d: %v", i, err)
		}
		if got.DeliveryMethod != ReliableOrdered || got.Channel != 0 || len(got.Data) != 1 || got.Data[0] != byte(i) {
			t.Fatalf("packet %d = %+v", i, got)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := client.getChannelState(byte(ReliableOrdered), ReliableOrdered)
		st.mu.Lock()
		pending := len(st.pending)
		st.mu.Unlock()
		if pending == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	st := client.getChannelState(byte(ReliableOrdered), ReliableOrdered)
	st.mu.Lock()
	pending := len(st.pending)
	st.mu.Unlock()
	t.Fatalf("%d reliable ordered packets still pending after impaired delivery", pending)
}

func TestReliableUnorderedRecoversFromDeterministicLossReorderDuplicate(t *testing.T) {
	client, server, link := testMemoryConnPair(t)
	defer client.Close()
	defer server.Close()
	link.dropClientToServer(6)
	link.reorderNextClientToServer(5)
	link.duplicateNextClientToServer(5)

	const count = DefaultWindowSize - 8
	for i := range count {
		if _, err := client.WriteDelivery([]byte{byte(i)}, ReliableUnordered, 0); err != nil {
			t.Fatal(err)
		}
	}

	seen := make([]bool, count)
	for i := range count {
		_ = server.SetReadDeadline(time.Now().Add(5 * time.Second))
		got, err := server.ReadPacketEvent()
		if err != nil {
			t.Fatalf("packet %d: %v", i, err)
		}
		if got.DeliveryMethod != ReliableUnordered || got.Channel != 0 || len(got.Data) != 1 {
			t.Fatalf("packet %d = %+v", i, got)
		}
		idx := int(got.Data[0])
		if idx < 0 || idx >= count {
			t.Fatalf("packet %d has out-of-range index %d", i, idx)
		}
		if seen[idx] {
			t.Fatalf("duplicate reliable unordered packet %d delivered", idx)
		}
		seen[idx] = true
	}
	for i, ok := range seen {
		if !ok {
			t.Fatalf("missing reliable unordered packet %d", i)
		}
	}
	select {
	case p := <-server.readCh:
		t.Fatalf("extra reliable unordered packet delivered: %+v", p)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestReliableSequencedRecoversFromDroppedPacket(t *testing.T) {
	client, server, link := testMemoryConnPair(t)
	defer client.Close()
	defer server.Close()
	link.dropClientToServer(3)

	if _, err := client.WriteDelivery([]byte("latest"), ReliableSequenced, 0); err != nil {
		t.Fatal(err)
	}
	_ = server.SetReadDeadline(time.Now().Add(5 * time.Second))
	got, err := server.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Data) != "latest" || got.DeliveryMethod != ReliableSequenced || got.Channel != 0 {
		t.Fatalf("packet = %+v want latest reliable sequenced", got)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := client.getChannelState(byte(ReliableSequenced), ReliableSequenced)
		st.mu.Lock()
		pending := st.lastSent != nil
		st.mu.Unlock()
		if !pending {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("reliable sequenced packet was not acked after resend")
}

func TestReliableSequencedRecoversFromRandomizedImpairmentAcrossSequenceWrap(t *testing.T) {
	client, server, link := testMemoryConnPair(t)
	defer client.Close()
	defer server.Close()
	link.impairClientToServerRandom(0x715e, DefaultWindowSize*2, 120, 80, 100)

	const startSeq = MaxSequence - 32
	clientSt := client.getChannelState(byte(ReliableSequenced), ReliableSequenced)
	clientSt.mu.Lock()
	clientSt.localSeq = startSeq
	clientSt.mu.Unlock()
	serverSt := server.getChannelState(byte(ReliableSequenced), ReliableSequenced)
	serverSt.mu.Lock()
	serverSt.remoteSeq = startSeq
	serverSt.mu.Unlock()

	const count = DefaultWindowSize + 32
	for i := range count {
		if _, err := client.WriteDelivery([]byte{byte(i)}, ReliableSequenced, 0); err != nil {
			t.Fatal(err)
		}
	}

	gotLatest := false
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		_ = server.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		got, err := server.ReadPacketEvent()
		if err != nil {
			continue
		}
		if got.DeliveryMethod != ReliableSequenced || got.Channel != 0 || len(got.Data) != 1 {
			t.Fatalf("packet = %+v want reliable sequenced", got)
		}
		if got.Data[0] == byte(count-1) {
			gotLatest = true
			break
		}
	}
	if !gotLatest {
		t.Fatal("latest reliable sequenced packet was not delivered after randomized impairment")
	}

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		clientSt.mu.Lock()
		pending := clientSt.lastSent != nil
		clientSt.mu.Unlock()
		if !pending {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("reliable sequenced latest packet was not acked after randomized impairment")
}

func TestReliableOrderedRecoversFromPeriodicLossPastDefaultWindow(t *testing.T) {
	client, server, link := testMemoryConnPair(t)
	defer client.Close()
	defer server.Close()
	link.dropEveryNthClientToServer(3, DefaultWindowSize+24)

	const count = DefaultWindowSize + 32
	for i := range count {
		if _, err := client.WriteDelivery([]byte{byte(i)}, ReliableOrdered, 0); err != nil {
			t.Fatal(err)
		}
	}
	for i := range count {
		_ = server.SetReadDeadline(time.Now().Add(8 * time.Second))
		got, err := server.ReadPacketEvent()
		if err != nil {
			t.Fatalf("packet %d: %v", i, err)
		}
		if got.DeliveryMethod != ReliableOrdered || got.Channel != 0 || len(got.Data) != 1 || got.Data[0] != byte(i) {
			t.Fatalf("packet %d = %+v", i, got)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := client.getChannelState(byte(ReliableOrdered), ReliableOrdered)
		st.mu.Lock()
		pending := len(st.pending)
		st.mu.Unlock()
		if pending == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	st := client.getChannelState(byte(ReliableOrdered), ReliableOrdered)
	st.mu.Lock()
	pending := len(st.pending)
	st.mu.Unlock()
	t.Fatalf("%d reliable ordered packets still pending after periodic loss", pending)
}

func TestReliableOrderedRecoversFromRandomizedImpairmentPastDefaultWindow(t *testing.T) {
	client, server, link := testMemoryConnPair(t)
	defer client.Close()
	defer server.Close()
	link.impairClientToServerRandom(0x5eed, DefaultWindowSize*2, 120, 80, 100)

	const count = DefaultWindowSize + 48
	for i := range count {
		if _, err := client.WriteDelivery([]byte{byte(i)}, ReliableOrdered, 0); err != nil {
			t.Fatal(err)
		}
	}
	for i := range count {
		_ = server.SetReadDeadline(time.Now().Add(10 * time.Second))
		got, err := server.ReadPacketEvent()
		if err != nil {
			t.Fatalf("packet %d: %v", i, err)
		}
		if got.DeliveryMethod != ReliableOrdered || got.Channel != 0 || len(got.Data) != 1 || got.Data[0] != byte(i) {
			t.Fatalf("packet %d = %+v", i, got)
		}
	}
}

func TestReliableOrderedRecoversFromRandomizedImpairmentAcrossSequenceWrap(t *testing.T) {
	client, server, link := testMemoryConnPair(t)
	defer client.Close()
	defer server.Close()
	link.impairClientToServerRandom(0x51a7e, DefaultWindowSize*2, 120, 80, 100)

	const startSeq = MaxSequence - 32
	clientSt := client.getChannelState(byte(ReliableOrdered), ReliableOrdered)
	clientSt.mu.Lock()
	clientSt.localWindowStart = startSeq
	clientSt.localSeq = startSeq
	clientSt.mu.Unlock()
	serverSt := server.getChannelState(byte(ReliableOrdered), ReliableOrdered)
	serverSt.mu.Lock()
	serverSt.remoteWindowStart = startSeq
	serverSt.remoteOrderSeq = startSeq
	serverSt.mu.Unlock()

	const count = DefaultWindowSize + 32
	for i := range count {
		if _, err := client.WriteDelivery([]byte{byte(i)}, ReliableOrdered, 0); err != nil {
			t.Fatal(err)
		}
	}
	for i := range count {
		_ = server.SetReadDeadline(time.Now().Add(10 * time.Second))
		got, err := server.ReadPacketEvent()
		if err != nil {
			t.Fatalf("packet %d: %v", i, err)
		}
		if got.DeliveryMethod != ReliableOrdered || got.Channel != 0 || len(got.Data) != 1 || got.Data[0] != byte(i) {
			t.Fatalf("packet %d = %+v", i, got)
		}
	}
}

func TestReliableUnorderedRecoversFromRandomizedImpairmentPastDefaultWindow(t *testing.T) {
	client, server, link := testMemoryConnPair(t)
	defer client.Close()
	defer server.Close()
	link.impairClientToServerRandom(0xabad1dea, DefaultWindowSize*2, 120, 80, 100)

	const count = DefaultWindowSize + 48
	for i := range count {
		if _, err := client.WriteDelivery([]byte{byte(i)}, ReliableUnordered, 0); err != nil {
			t.Fatal(err)
		}
	}

	seen := make([]bool, count)
	for i := range count {
		_ = server.SetReadDeadline(time.Now().Add(10 * time.Second))
		got, err := server.ReadPacketEvent()
		if err != nil {
			t.Fatalf("packet %d: %v", i, err)
		}
		if got.DeliveryMethod != ReliableUnordered || got.Channel != 0 || len(got.Data) != 1 {
			t.Fatalf("packet %d = %+v", i, got)
		}
		idx := int(got.Data[0])
		if idx < 0 || idx >= count {
			t.Fatalf("packet %d has out-of-range index %d", i, idx)
		}
		if seen[idx] {
			t.Fatalf("duplicate reliable unordered packet %d delivered", idx)
		}
		seen[idx] = true
	}
	for i, ok := range seen {
		if !ok {
			t.Fatalf("missing reliable unordered packet %d", i)
		}
	}
}

func TestReliableUnorderedRecoversFromRandomizedImpairmentAcrossSequenceWrap(t *testing.T) {
	client, server, link := testMemoryConnPair(t)
	defer client.Close()
	defer server.Close()
	link.impairClientToServerRandom(0xc0ffee, DefaultWindowSize*2, 120, 80, 100)

	const startSeq = MaxSequence - 32
	clientSt := client.getChannelState(byte(ReliableUnordered), ReliableUnordered)
	clientSt.mu.Lock()
	clientSt.localWindowStart = startSeq
	clientSt.localSeq = startSeq
	clientSt.mu.Unlock()
	serverSt := server.getChannelState(byte(ReliableUnordered), ReliableUnordered)
	serverSt.mu.Lock()
	serverSt.remoteWindowStart = startSeq
	serverSt.mu.Unlock()

	const count = DefaultWindowSize + 32
	for i := range count {
		if _, err := client.WriteDelivery([]byte{byte(i)}, ReliableUnordered, 0); err != nil {
			t.Fatal(err)
		}
	}

	seen := make([]bool, count)
	for i := range count {
		_ = server.SetReadDeadline(time.Now().Add(10 * time.Second))
		got, err := server.ReadPacketEvent()
		if err != nil {
			t.Fatalf("packet %d: %v", i, err)
		}
		if got.DeliveryMethod != ReliableUnordered || got.Channel != 0 || len(got.Data) != 1 {
			t.Fatalf("packet %d = %+v", i, got)
		}
		idx := int(got.Data[0])
		if idx < 0 || idx >= count {
			t.Fatalf("packet %d has out-of-range index %d", i, idx)
		}
		if seen[idx] {
			t.Fatalf("duplicate reliable unordered packet %d delivered", idx)
		}
		seen[idx] = true
	}
	for i, ok := range seen {
		if !ok {
			t.Fatalf("missing reliable unordered packet %d", i)
		}
	}
}

func TestReliableChannelsRecoverUnderVariableResendTiming(t *testing.T) {
	tests := []struct {
		name   string
		method DeliveryMethod
	}{
		{name: "ordered", method: ReliableOrdered},
		{name: "unordered", method: ReliableUnordered},
		{name: "sequenced", method: ReliableSequenced},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, server, link := testMemoryConnPair(t)
			defer client.Close()
			defer server.Close()

			link.delayClientToServer(
				180*time.Millisecond,
				25*time.Millisecond,
				145*time.Millisecond,
				60*time.Millisecond,
				210*time.Millisecond,
				35*time.Millisecond,
				130*time.Millisecond,
				75*time.Millisecond,
			)

			const count = DefaultWindowSize + 12
			_ = client.SetWriteDeadline(time.Now().Add(5 * time.Second))
			for i := range count {
				if _, err := client.WriteDelivery([]byte{byte(i)}, tt.method, 0); err != nil {
					t.Fatalf("write %d: %v", i, err)
				}
			}

			switch tt.method {
			case ReliableOrdered:
				for i := range count {
					_ = server.SetReadDeadline(time.Now().Add(10 * time.Second))
					got, err := server.ReadPacketEvent()
					if err != nil {
						t.Fatalf("packet %d: %v", i, err)
					}
					if got.DeliveryMethod != ReliableOrdered || got.Channel != 0 || len(got.Data) != 1 || got.Data[0] != byte(i) {
						t.Fatalf("packet %d = %+v", i, got)
					}
				}
			case ReliableUnordered:
				seen := make([]bool, count)
				for i := range count {
					_ = server.SetReadDeadline(time.Now().Add(10 * time.Second))
					got, err := server.ReadPacketEvent()
					if err != nil {
						t.Fatalf("packet %d: %v", i, err)
					}
					if got.DeliveryMethod != ReliableUnordered || got.Channel != 0 || len(got.Data) != 1 {
						t.Fatalf("packet %d = %+v", i, got)
					}
					idx := int(got.Data[0])
					if idx < 0 || idx >= count {
						t.Fatalf("packet %d has out-of-range index %d", i, idx)
					}
					if seen[idx] {
						t.Fatalf("duplicate reliable unordered packet %d delivered", idx)
					}
					seen[idx] = true
				}
				for i, ok := range seen {
					if !ok {
						t.Fatalf("missing reliable unordered packet %d", i)
					}
				}
			case ReliableSequenced:
				gotLatest := false
				deadline := time.Now().Add(10 * time.Second)
				for time.Now().Before(deadline) {
					_ = server.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
					got, err := server.ReadPacketEvent()
					if err != nil {
						continue
					}
					if got.DeliveryMethod != ReliableSequenced || got.Channel != 0 || len(got.Data) != 1 {
						t.Fatalf("packet = %+v want reliable sequenced", got)
					}
					if got.Data[0] == byte(count-1) {
						gotLatest = true
						break
					}
				}
				if !gotLatest {
					t.Fatal("latest reliable sequenced packet was not delivered")
				}
			}

			st := client.getChannelState(byte(tt.method), tt.method)
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				st.mu.Lock()
				pending := len(st.pending)
				lastSent := st.lastSent != nil
				st.mu.Unlock()
				if pending == 0 && !lastSent {
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
			st.mu.Lock()
			pending := len(st.pending)
			lastSent := st.lastSent != nil
			st.mu.Unlock()
			t.Fatalf("pending=%d lastSent=%v after variable resend timing", pending, lastSent)
		})
	}
}

func TestReliableChannelsRecoverAcrossBroaderRandomizedImpairmentMatrix(t *testing.T) {
	type profile struct {
		name              string
		seed              int64
		startSeq          uint16
		count             int
		limit             int
		dropPermille      int
		duplicatePermille int
		reorderPermille   int
	}

	methods := []struct {
		name   string
		method DeliveryMethod
	}{
		{name: "ordered", method: ReliableOrdered},
		{name: "unordered", method: ReliableUnordered},
		{name: "sequenced", method: ReliableSequenced},
	}
	profiles := []profile{
		{
			name:              "moderate-no-wrap",
			seed:              0x101,
			count:             DefaultWindowSize + 24,
			limit:             DefaultWindowSize * 2,
			dropPermille:      90,
			duplicatePermille: 70,
			reorderPermille:   180,
		},
		{
			name:              "heavy-across-wrap",
			seed:              0x202,
			startSeq:          MaxSequence - 24,
			count:             DefaultWindowSize + 40,
			limit:             DefaultWindowSize * 3,
			dropPermille:      150,
			duplicatePermille: 120,
			reorderPermille:   240,
		},
	}

	for _, method := range methods {
		for _, p := range profiles {
			t.Run(method.name+"/"+p.name, func(t *testing.T) {
				client, server, link := testMemoryConnPair(t)
				defer client.Close()
				defer server.Close()
				link.impairClientToServerRandom(p.seed, p.limit, p.dropPermille, p.duplicatePermille, p.reorderPermille)
				if p.startSeq != 0 {
					setReliableTestSequenceStart(client, server, method.method, p.startSeq)
				}

				_ = client.SetWriteDeadline(time.Now().Add(5 * time.Second))
				for i := range p.count {
					if _, err := client.WriteDelivery([]byte{byte(i)}, method.method, 0); err != nil {
						t.Fatalf("write %d: %v", i, err)
					}
				}

				switch method.method {
				case ReliableOrdered:
					for i := range p.count {
						_ = server.SetReadDeadline(time.Now().Add(10 * time.Second))
						got, err := server.ReadPacketEvent()
						if err != nil {
							t.Fatalf("packet %d: %v", i, err)
						}
						if got.DeliveryMethod != ReliableOrdered || got.Channel != 0 || len(got.Data) != 1 || got.Data[0] != byte(i) {
							t.Fatalf("packet %d = %+v", i, got)
						}
					}
				case ReliableUnordered:
					seen := make([]bool, p.count)
					for i := range p.count {
						_ = server.SetReadDeadline(time.Now().Add(10 * time.Second))
						got, err := server.ReadPacketEvent()
						if err != nil {
							t.Fatalf("packet %d: %v", i, err)
						}
						if got.DeliveryMethod != ReliableUnordered || got.Channel != 0 || len(got.Data) != 1 {
							t.Fatalf("packet %d = %+v", i, got)
						}
						idx := int(got.Data[0])
						if idx < 0 || idx >= p.count {
							t.Fatalf("packet %d has out-of-range index %d", i, idx)
						}
						if seen[idx] {
							t.Fatalf("duplicate reliable unordered packet %d delivered", idx)
						}
						seen[idx] = true
					}
					for i, ok := range seen {
						if !ok {
							t.Fatalf("missing reliable unordered packet %d", i)
						}
					}
				case ReliableSequenced:
					gotLatest := false
					deadline := time.Now().Add(10 * time.Second)
					for time.Now().Before(deadline) {
						_ = server.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
						got, err := server.ReadPacketEvent()
						if err != nil {
							continue
						}
						if got.DeliveryMethod != ReliableSequenced || got.Channel != 0 || len(got.Data) != 1 {
							t.Fatalf("packet = %+v want reliable sequenced", got)
						}
						if got.Data[0] == byte(p.count-1) {
							gotLatest = true
							break
						}
					}
					if !gotLatest {
						t.Fatal("latest reliable sequenced packet was not delivered")
					}
				}

				assertReliableSenderDrained(t, client, method.method)
			})
		}
	}
}

func setReliableTestSequenceStart(client, server *Conn, method DeliveryMethod, startSeq uint16) {
	clientSt := client.getChannelState(byte(method), method)
	clientSt.mu.Lock()
	clientSt.localWindowStart = startSeq
	clientSt.localSeq = startSeq
	clientSt.mu.Unlock()

	serverSt := server.getChannelState(byte(method), method)
	serverSt.mu.Lock()
	serverSt.remoteWindowStart = startSeq
	switch method {
	case ReliableOrdered:
		serverSt.remoteOrderSeq = startSeq
	case ReliableSequenced:
		serverSt.remoteSeq = startSeq
	}
	serverSt.mu.Unlock()
}

func assertReliableSenderDrained(t *testing.T, c *Conn, method DeliveryMethod) {
	t.Helper()
	st := c.getChannelState(byte(method), method)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st.mu.Lock()
		pending := len(st.pending)
		lastSent := st.lastSent != nil
		st.mu.Unlock()
		if pending == 0 && !lastSent {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	st.mu.Lock()
	pending := len(st.pending)
	lastSent := st.lastSent != nil
	st.mu.Unlock()
	t.Fatalf("reliable sender still pending=%d lastSent=%v", pending, lastSent)
}

func TestReliableOrderedAckWindowAdvancesPastDefaultWindow(t *testing.T) {
	client, server := testMemoryConnPairOnly(t)
	defer client.Close()
	defer server.Close()

	const count = DefaultWindowSize + 16
	for i := range count {
		if _, err := client.WriteDelivery([]byte{byte(i)}, ReliableOrdered, 0); err != nil {
			t.Fatal(err)
		}
	}
	for i := range count {
		_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
		p, err := server.ReadPacketEvent()
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Data) != 1 || p.Data[0] != byte(i) {
			t.Fatalf("packet %d = %v", i, p.Data)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := client.getChannelState(byte(ReliableOrdered), ReliableOrdered)
		st.mu.Lock()
		pending := len(st.pending)
		st.mu.Unlock()
		if pending == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	st := client.getChannelState(byte(ReliableOrdered), ReliableOrdered)
	st.mu.Lock()
	pending := len(st.pending)
	st.mu.Unlock()
	t.Fatalf("%d reliable ordered packets still pending after ACK window advance", pending)
}

func TestReliableAckClearsPendingAcrossSequenceWrap(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)
	st := c.getChannelState(byte(ReliableOrdered), ReliableOrdered)
	st.mu.Lock()
	st.localWindowStart = MaxSequence - 2
	st.localSeq = 2
	for _, seq := range []uint16{MaxSequence - 2, MaxSequence - 1, 0, 1} {
		st.pending[seq] = &pendingPacket{data: []byte{byte(seq)}}
	}
	st.mu.Unlock()

	ack := protocol.NewPacket(protocol.PropertyAck, ackBytes)
	ack.SetChannelID(byte(ReliableOrdered))
	ack.SetSequence(MaxSequence - 2)
	for _, seq := range []uint16{MaxSequence - 2, MaxSequence - 1, 0, 1} {
		ackIdx := int(seq) % DefaultWindowSize
		ack.Data[protocol.ChanneledHeaderSize+ackIdx/8] |= 1 << (ackIdx % 8)
	}

	c.handleAck(ack)
	st.mu.Lock()
	pending := len(st.pending)
	windowStart := st.localWindowStart
	st.mu.Unlock()
	if pending != 0 {
		t.Fatalf("pending = %d want 0", pending)
	}
	if windowStart != 2 {
		t.Fatalf("local window start = %d want 2", windowStart)
	}
}

func TestReliableOrderedDeliversAcrossSequenceWrap(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)
	st := c.getChannelState(byte(ReliableOrdered), ReliableOrdered)
	st.mu.Lock()
	st.remoteWindowStart = MaxSequence - 2
	st.remoteOrderSeq = MaxSequence - 2
	st.mu.Unlock()

	orderedPayloads := map[uint16]byte{MaxSequence - 2: 10, MaxSequence - 1: 11, 0: 12, 1: 13}
	for _, seq := range []uint16{MaxSequence - 2, MaxSequence - 1, 0, 1} {
		p := c.makeDataPacket([]byte{orderedPayloads[seq]}, ReliableOrdered, 0, false)
		p.SetSequence(seq)
		c.handleDataPacket(p)
	}

	for _, want := range []byte{10, 11, 12, 13} {
		got, err := c.ReadPacketEvent()
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Data) != 1 || got.Data[0] != want || got.DeliveryMethod != ReliableOrdered {
			t.Fatalf("packet = %+v want byte %d reliable ordered", got, want)
		}
	}
}

func TestReliableOrderedSuppressesDuplicatesAcrossWrapWithReorder(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)
	st := c.getChannelState(byte(ReliableOrdered), ReliableOrdered)
	st.mu.Lock()
	st.remoteWindowStart = MaxSequence - 4
	st.remoteOrderSeq = MaxSequence - 4
	st.mu.Unlock()

	payloads := map[uint16]byte{
		MaxSequence - 4: 30,
		MaxSequence - 3: 31,
		MaxSequence - 2: 32,
		MaxSequence - 1: 33,
		0:               34,
		1:               35,
	}
	for _, seq := range []uint16{MaxSequence - 2, 1, MaxSequence - 4, MaxSequence - 3, 0, MaxSequence - 2, MaxSequence - 1, 1} {
		p := c.makeDataPacket([]byte{payloads[seq]}, ReliableOrdered, 0, false)
		p.SetSequence(seq)
		c.handleDataPacket(p)
	}

	for _, want := range []byte{30, 31, 32, 33, 34, 35} {
		got, err := c.ReadPacketEvent()
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Data) != 1 || got.Data[0] != want || got.DeliveryMethod != ReliableOrdered {
			t.Fatalf("packet = %+v want byte %d reliable ordered", got, want)
		}
	}
	select {
	case p := <-c.readCh:
		t.Fatalf("extra ordered packet delivered across wrap: %+v", p)
	default:
	}
}

func TestReliableUnorderedSuppressesDuplicatesAcrossSequenceWrap(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)
	st := c.getChannelState(byte(ReliableUnordered), ReliableUnordered)
	st.mu.Lock()
	st.remoteWindowStart = MaxSequence - 2
	st.mu.Unlock()

	unorderedPayloads := map[uint16]byte{MaxSequence - 2: 20, MaxSequence - 1: 21, 0: 22, 1: 23}
	for _, seq := range []uint16{MaxSequence - 2, MaxSequence - 1, 0, 1, 0} {
		p := c.makeDataPacket([]byte{unorderedPayloads[seq]}, ReliableUnordered, 0, false)
		p.SetSequence(seq)
		c.handleDataPacket(p)
	}

	for _, want := range []byte{20, 21, 22, 23} {
		got, err := c.ReadPacketEvent()
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Data) != 1 || got.Data[0] != want || got.DeliveryMethod != ReliableUnordered {
			t.Fatalf("packet = %+v want byte %d reliable unordered", got, want)
		}
	}
	select {
	case p := <-c.readCh:
		t.Fatalf("duplicate delivered across wrap: %+v", p)
	default:
	}
}

func TestReliableUnorderedAckWindowMatchesLiteNetLibUntilAheadPacket(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)

	first := c.makeDataPacket([]byte("first"), ReliableUnordered, 0, false)
	first.SetSequence(0)
	c.handleDataPacket(first)

	st := c.getChannelState(byte(ReliableUnordered), ReliableUnordered)
	st.mu.Lock()
	windowStart := st.remoteWindowStart
	ack := st.makeAckPacket()
	ackBitSet := ack.Data[protocol.ChanneledHeaderSize]&1 != 0
	ackBitStillStored := st.ackBits[0]&1 != 0
	st.mu.Unlock()

	if windowStart != 0 {
		t.Fatalf("remote window start = %d want 0", windowStart)
	}
	if ack.Sequence() != 0 || !ackBitSet || !ackBitStillStored {
		t.Fatalf("ack sequence=%d bit=%v stored=%v, want sequence 0 with retained bit", ack.Sequence(), ackBitSet, ackBitStillStored)
	}
}

func TestReliableUnorderedSuppressesDuplicatesAcrossWrapWithReorder(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)
	st := c.getChannelState(byte(ReliableUnordered), ReliableUnordered)
	st.mu.Lock()
	st.remoteWindowStart = MaxSequence - 4
	st.mu.Unlock()

	payloads := map[uint16]byte{
		MaxSequence - 4: 40,
		MaxSequence - 3: 41,
		MaxSequence - 2: 42,
		MaxSequence - 1: 43,
		0:               44,
		1:               45,
	}
	for _, seq := range []uint16{MaxSequence - 2, 1, MaxSequence - 4, MaxSequence - 3, 0, MaxSequence - 2, MaxSequence - 1, 1} {
		p := c.makeDataPacket([]byte{payloads[seq]}, ReliableUnordered, 0, false)
		p.SetSequence(seq)
		c.handleDataPacket(p)
	}

	seen := make(map[byte]bool)
	for range payloads {
		got, err := c.ReadPacketEvent()
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Data) != 1 || got.DeliveryMethod != ReliableUnordered {
			t.Fatalf("packet = %+v want reliable unordered", got)
		}
		if seen[got.Data[0]] {
			t.Fatalf("duplicate payload delivered: %d", got.Data[0])
		}
		seen[got.Data[0]] = true
	}
	for _, want := range []byte{40, 41, 42, 43, 44, 45} {
		if !seen[want] {
			t.Fatalf("missing payload %d", want)
		}
	}
	select {
	case p := <-c.readCh:
		t.Fatalf("extra unordered packet delivered across wrap: %+v", p)
	default:
	}
}

func TestReliableUnorderedSlidesReceiveWindowForAheadPacket(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)

	p := c.makeDataPacket([]byte("ahead"), ReliableUnordered, 0, false)
	p.SetSequence(DefaultWindowSize)
	c.handleDataPacket(p)

	got, err := c.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Data) != "ahead" || got.DeliveryMethod != ReliableUnordered {
		t.Fatalf("packet = %+v want ahead reliable unordered", got)
	}

	st := c.getChannelState(byte(ReliableUnordered), ReliableUnordered)
	st.mu.Lock()
	windowStart := st.remoteWindowStart
	st.mu.Unlock()
	if windowStart != 1 {
		t.Fatalf("remote window start = %d want 1", windowStart)
	}

	c.handleDataPacket(p)
	select {
	case duplicate := <-c.readCh:
		t.Fatalf("duplicate delivered after window slide: %+v", duplicate)
	default:
	}
}

func TestReliableOrderedSlidesReceiveWindowForAheadPacket(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)
	st := c.getChannelState(byte(ReliableOrdered), ReliableOrdered)
	st.mu.Lock()
	st.remoteOrderSeq = DefaultWindowSize
	st.mu.Unlock()

	p := c.makeDataPacket([]byte("ordered-ahead"), ReliableOrdered, 0, false)
	p.SetSequence(DefaultWindowSize)
	c.handleDataPacket(p)

	got, err := c.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Data) != "ordered-ahead" || got.DeliveryMethod != ReliableOrdered {
		t.Fatalf("packet = %+v want ahead reliable ordered", got)
	}

	st.mu.Lock()
	windowStart := st.remoteWindowStart
	orderSeq := st.remoteOrderSeq
	st.mu.Unlock()
	if windowStart != 1 {
		t.Fatalf("remote window start = %d want 1", windowStart)
	}
	if orderSeq != DefaultWindowSize+1 {
		t.Fatalf("remote order seq = %d want %d", orderSeq, DefaultWindowSize+1)
	}
}

func TestReliableOrderedAheadPacketSlidesWindowAndDropsOlderGap(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)

	ahead := c.makeDataPacket([]byte("ahead"), ReliableOrdered, 0, false)
	ahead.SetSequence(DefaultWindowSize)
	c.handleDataPacket(ahead)
	select {
	case p := <-c.readCh:
		t.Fatalf("ahead packet delivered: %+v", p)
	default:
	}

	first := c.makeDataPacket([]byte("first"), ReliableOrdered, 0, false)
	first.SetSequence(0)
	c.handleDataPacket(first)
	select {
	case p := <-c.readCh:
		t.Fatalf("older gap packet delivered after window slide: %+v", p)
	default:
	}

	st := c.getChannelState(byte(ReliableOrdered), ReliableOrdered)
	st.mu.Lock()
	windowStart := st.remoteWindowStart
	orderSeq := st.remoteOrderSeq
	st.mu.Unlock()
	if windowStart != 1 {
		t.Fatalf("remote window start = %d want 1", windowStart)
	}
	if orderSeq != 0 {
		t.Fatalf("remote order seq = %d want 0", orderSeq)
	}
}

func TestReliableOrderedSuppressesDeliveredDuplicate(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)

	p := c.makeDataPacket([]byte("once"), ReliableOrdered, 0, false)
	p.SetSequence(0)
	c.handleDataPacket(p)

	got, err := c.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Data) != "once" || got.DeliveryMethod != ReliableOrdered {
		t.Fatalf("packet = %+v want once reliable ordered", got)
	}

	c.handleDataPacket(p)
	select {
	case duplicate := <-c.readCh:
		t.Fatalf("duplicate delivered: %+v", duplicate)
	default:
	}
}

func TestReliableOrderedMergedSuppressesDeliveredDuplicate(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)

	payload := []byte("merged-once")
	p := protocol.NewPacket(protocol.PropertyReliableMerged, 2+len(payload))
	p.SetChannelID(byte(ReliableOrdered))
	p.SetSequence(0)
	binary.LittleEndian.PutUint16(p.Data[protocol.ChanneledHeaderSize:], uint16(len(payload)))
	copy(p.Data[protocol.ChanneledHeaderSize+2:], payload)

	c.handleDataPacket(p)
	got, err := c.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Data) != string(payload) || got.DeliveryMethod != ReliableOrdered {
		t.Fatalf("packet = %+v want reliable ordered merged payload", got)
	}

	c.handleDataPacket(p)
	select {
	case duplicate := <-c.readCh:
		t.Fatalf("duplicate reliable merged delivered: %+v", duplicate)
	default:
	}
}

func TestWriteDeliveryEvent(t *testing.T) {
	client, server := testConnPair(t)
	defer client.Close()
	defer server.Close()

	if _, err := client.WriteDeliveryEvent([]byte("event"), ReliableOrdered, 0, "event-id"); err != nil {
		t.Fatal(err)
	}
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	p, err := server.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if string(p.Data) != "event" {
		t.Fatalf("bad packet: %q", p.Data)
	}

	select {
	case evt := <-client.DeliveryEvents():
		if evt.UserData != "event-id" {
			t.Fatalf("bad user data: %v", evt.UserData)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("delivery event timed out")
	}
}

func TestWriteDeliveryEventFragmentedFiresOnce(t *testing.T) {
	client, server := testConnPair(t)
	defer client.Close()
	defer server.Close()

	payload := bytes.Repeat([]byte{7}, MaxPacketSize*2)
	if _, err := client.WriteDeliveryEvent(payload, ReliableOrdered, 0, "fragmented-id"); err != nil {
		t.Fatal(err)
	}
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	p, err := server.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(p.Data, payload) {
		t.Fatalf("payload mismatch: %d != %d", len(p.Data), len(payload))
	}

	select {
	case evt := <-client.DeliveryEvents():
		if evt.UserData != "fragmented-id" {
			t.Fatalf("bad user data: %v", evt.UserData)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("delivery event timed out")
	}
	select {
	case evt := <-client.DeliveryEvents():
		t.Fatalf("unexpected second event: %+v", evt)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestCloseWithDataRecordsRemoteDisconnectInfo(t *testing.T) {
	client, server := testConnPair(t)
	defer server.Close()

	if err := client.CloseWithData([]byte("bye")); err != nil {
		t.Fatal(err)
	}
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err := server.ReadPacketEvent()
	if err == nil {
		t.Fatal("expected read error after remote close")
	}
	info := server.DisconnectInfo()
	if info.Reason != DisconnectReasonRemoteConnectionClose || string(info.Data) != "bye" {
		t.Fatalf("bad disconnect info: reason=%d data=%q err=%v", info.Reason, info.Data, info.Err)
	}
	if data := server.DisconnectData(); string(data) != "bye" {
		t.Fatalf("bad disconnect data: %q", data)
	}
}

func TestPacketLayerListenerConnectedPath(t *testing.T) {
	conf := ListenConfig{ExtraPacketLayer: NewCRC32CLayer()}
	listener, err := conf.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	accepted := make(chan *Conn, 1)
	go func() {
		rawConn, err := listener.Accept()
		if err == nil {
			conn := rawConn.(*Conn)
			accepted <- conn
		}
	}()
	client, err := Dialer{ExtraPacketLayer: NewCRC32CLayer()}.Dial(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	var server *Conn
	select {
	case server = <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("accept timed out")
	}
	defer server.Close()

	if _, err := client.WriteDelivery([]byte("layered"), ReliableOrdered, 0); err != nil {
		t.Fatal(err)
	}
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	p, err := server.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if string(p.Data) != "layered" {
		t.Fatalf("bad payload: %q", p.Data)
	}
}

func TestWriteMergedReliableOrdered(t *testing.T) {
	client, server := testConnPair(t)
	defer client.Close()
	defer server.Close()

	n, err := client.WriteMerged([][]byte{[]byte("one"), []byte("two")}, ReliableOrdered, 1)
	if err != nil {
		t.Fatal(err)
	}
	if n != len("one")+len("two") {
		t.Fatalf("written = %d", n)
	}
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	for _, want := range []string{"one", "two"} {
		p, err := server.ReadPacketEvent()
		if err != nil {
			t.Fatal(err)
		}
		if string(p.Data) != want || p.DeliveryMethod != ReliableOrdered || p.Channel != 1 {
			t.Fatalf("packet = data %q method %d channel %d", p.Data, p.DeliveryMethod, p.Channel)
		}
	}
}

func TestPingPong(t *testing.T) {
	listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	listener.PongData([]byte("pong"))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	pong, err := Dialer{PingData: []byte("ping")}.PingContext(ctx, listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if string(pong) != "pong" {
		t.Fatalf("pong = %q", pong)
	}
}

func TestSequencedDropsOlderPacket(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, nil)
	defer c.closeLocal(ErrConnClosed)
	ch := byte(1*4 + byte(Sequenced))
	newer := c.makeDataPacket([]byte("new"), Sequenced, 1, false)
	newer.SetSequence(2)
	older := c.makeDataPacket([]byte("old"), Sequenced, 1, false)
	older.SetSequence(1)

	c.handleDataPacket(newer)
	c.handleDataPacket(older)

	got, err := c.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Data) != "new" || got.Channel != 1 || got.DeliveryMethod != Sequenced {
		t.Fatalf("bad packet: %+v", got)
	}
	select {
	case p := <-c.readCh:
		t.Fatalf("older packet delivered on channel %d: %q", ch, p.Data)
	default:
	}
}

func TestSequencedRejectsInitialZeroAndDuplicate(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, nil)
	defer c.closeLocal(ErrConnClosed)

	zero := c.makeDataPacket([]byte("zero"), Sequenced, 0, false)
	zero.SetSequence(0)
	first := c.makeDataPacket([]byte("first"), Sequenced, 0, false)
	first.SetSequence(1)

	c.handleDataPacket(zero)
	select {
	case p := <-c.readCh:
		t.Fatalf("initial zero sequence delivered: %+v", p)
	default:
	}

	c.handleDataPacket(first)
	got, err := c.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Data) != "first" || got.DeliveryMethod != Sequenced {
		t.Fatalf("packet = %+v want first sequenced", got)
	}

	c.handleDataPacket(first)
	select {
	case p := <-c.readCh:
		t.Fatalf("duplicate sequenced packet delivered: %+v", p)
	default:
	}
}

func TestSequencedDuplicateSuppressionRandomizedMatrixAcrossWrap(t *testing.T) {
	type sequencedItem struct {
		seq  uint16
		data byte
	}

	methods := []DeliveryMethod{Sequenced, ReliableSequenced}
	seeds := []int64{
		0x11, 0x22, 0x33, 0x44,
		0x55, 0x66, 0x77, 0x88,
		0x99, 0xaa, 0xbb, 0xcc,
		0xdd, 0xee, 0xff, 0x123,
	}
	for _, method := range methods {
		for _, seed := range seeds {
			t.Run(fmt.Sprintf("method-%d-seed-%x", method, seed), func(t *testing.T) {
				c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
				defer c.closeLocal(ErrConnClosed)

				channel := byte(1 + seed%4)
				start := uint16(MaxSequence - 18 + int(seed)%7)
				st := c.getChannelState(channel*4+byte(method), method)
				st.mu.Lock()
				st.remoteSeq = start
				st.mu.Unlock()

				rng := rand.New(rand.NewSource(seed))
				stream := make([]sequencedItem, 0, 96)
				oldSeq := uint16((int(start) - 1 + MaxSequence) % MaxSequence)
				for block := 0; block < 16; block++ {
					if rng.Intn(3) == 0 {
						stream = append(stream, sequencedItem{seq: oldSeq, data: 0xee})
					}
					offsets := []int{block*4 + 1, block*4 + 2, block*4 + 3, block*4 + 4}
					rng.Shuffle(len(offsets), func(i, j int) {
						offsets[i], offsets[j] = offsets[j], offsets[i]
					})
					for _, offset := range offsets {
						item := sequencedItem{
							seq:  uint16((int(start) + offset) % MaxSequence),
							data: byte(offset),
						}
						stream = append(stream, item)
						if rng.Intn(2) == 0 {
							stream = append(stream, item)
						}
						if offset > 2 && rng.Intn(3) == 0 {
							stream = append(stream, sequencedItem{
								seq:  uint16((int(start) + offset - 2) % MaxSequence),
								data: byte(offset - 2),
							})
						}
					}
				}

				expected := make([]sequencedItem, 0, len(stream))
				remoteSeq := start
				for _, item := range stream {
					if relativeSequenceNumber(int(item.seq), int(remoteSeq)) <= 0 {
						continue
					}
					remoteSeq = item.seq
					expected = append(expected, item)
				}

				for _, item := range stream {
					p := c.makeDataPacket([]byte{item.data}, method, channel, false)
					p.SetSequence(item.seq)
					c.handleDataPacket(p)
				}

				for i, want := range expected {
					got, err := c.ReadPacketEvent()
					if err != nil {
						t.Fatalf("packet %d: %v", i, err)
					}
					if got.DeliveryMethod != method || got.Channel != channel || len(got.Data) != 1 || got.Data[0] != want.data {
						t.Fatalf("packet %d = %+v want method=%d channel=%d data=%d", i, got, method, channel, want.data)
					}
				}
				select {
				case p := <-c.readCh:
					t.Fatalf("unexpected extra sequenced packet: %+v", p)
				default:
				}
			})
		}
	}
}

func TestReliableSequencedDoesNotRegressAfterOlderPacket(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)

	newer := c.makeDataPacket([]byte("new"), ReliableSequenced, 0, false)
	newer.SetSequence(2)
	older := c.makeDataPacket([]byte("old"), ReliableSequenced, 0, false)
	older.SetSequence(1)

	c.handleDataPacket(newer)
	got, err := c.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Data) != "new" || got.DeliveryMethod != ReliableSequenced {
		t.Fatalf("bad first packet: %+v", got)
	}

	c.handleDataPacket(older)
	select {
	case p := <-c.readCh:
		t.Fatalf("older packet delivered: %q", p.Data)
	default:
	}

	c.handleDataPacket(newer)
	select {
	case p := <-c.readCh:
		t.Fatalf("newer duplicate delivered after older packet regressed sequence: %q", p.Data)
	default:
	}
}

func TestReliableSequencedSuppressesDuplicatesAcrossSequenceWrap(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)
	st := c.getChannelState(byte(ReliableSequenced), ReliableSequenced)
	st.mu.Lock()
	st.remoteSeq = MaxSequence - 2
	st.mu.Unlock()

	newer := c.makeDataPacket([]byte("max-1"), ReliableSequenced, 0, false)
	newer.SetSequence(MaxSequence - 1)
	wrapped := c.makeDataPacket([]byte("zero"), ReliableSequenced, 0, false)
	wrapped.SetSequence(0)
	next := c.makeDataPacket([]byte("one"), ReliableSequenced, 0, false)
	next.SetSequence(1)
	older := c.makeDataPacket([]byte("old"), ReliableSequenced, 0, false)
	older.SetSequence(MaxSequence - 2)

	for _, p := range []protocol.Packet{newer, older, newer, wrapped, newer, wrapped, next, older} {
		c.handleDataPacket(p)
	}

	for _, want := range []string{"max-1", "zero", "one"} {
		got, err := c.ReadPacketEvent()
		if err != nil {
			t.Fatal(err)
		}
		if string(got.Data) != want || got.DeliveryMethod != ReliableSequenced {
			t.Fatalf("packet = %+v want %q reliable sequenced", got, want)
		}
	}
	select {
	case p := <-c.readCh:
		t.Fatalf("extra reliable sequenced packet delivered across wrap: %+v", p)
	default:
	}
}

func TestReliableSequencedRejectsInitialZeroAndDuplicate(t *testing.T) {
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, discardOwner{})
	defer c.closeLocal(ErrConnClosed)

	zero := c.makeDataPacket([]byte("zero"), ReliableSequenced, 0, false)
	zero.SetSequence(0)
	first := c.makeDataPacket([]byte("first"), ReliableSequenced, 0, false)
	first.SetSequence(1)

	c.handleDataPacket(zero)
	select {
	case p := <-c.readCh:
		t.Fatalf("initial zero reliable sequenced packet delivered: %+v", p)
	default:
	}

	c.handleDataPacket(first)
	got, err := c.ReadPacketEvent()
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Data) != "first" || got.DeliveryMethod != ReliableSequenced {
		t.Fatalf("packet = %+v want first reliable sequenced", got)
	}

	c.handleDataPacket(first)
	select {
	case p := <-c.readCh:
		t.Fatalf("duplicate reliable sequenced packet delivered: %+v", p)
	default:
	}
}

func TestReliableSequencedAckUsesRemoteSequence(t *testing.T) {
	owner := newCaptureOwner()
	c := newConn(nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, ListenConfig{}, owner)
	defer c.closeLocal(ErrConnClosed)

	p := c.makeDataPacket([]byte("acked"), ReliableSequenced, 2, false)
	p.SetSequence(7)
	c.handleDataPacket(p)

	select {
	case raw := <-owner.packets:
		ack := protocol.Wrap(raw)
		if !ack.Verify() || ack.Property() != protocol.PropertyAck {
			t.Fatalf("packet = %x want ack", raw)
		}
		if ack.Size != protocol.ChanneledHeaderSize {
			t.Fatalf("ack size = %d want %d", ack.Size, protocol.ChanneledHeaderSize)
		}
		if ack.ChannelID() != 2*4+byte(ReliableSequenced) {
			t.Fatalf("ack channel = %d want %d", ack.ChannelID(), 2*4+byte(ReliableSequenced))
		}
		if ack.Sequence() != 7 {
			t.Fatalf("ack sequence = %d want 7", ack.Sequence())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ack timed out")
	}
}

func testConnPair(t *testing.T) (*Conn, *Conn) {
	t.Helper()
	listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	accepted := make(chan *Conn, 1)
	go func() {
		rawConn, err := listener.Accept()
		if err == nil {
			conn := rawConn.(*Conn)
			accepted <- conn
		}
	}()
	client, err := Dial(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	select {
	case server := <-accepted:
		return client, server
	case <-time.After(2 * time.Second):
		_ = client.Close()
		t.Fatal("accept timed out")
	}
	return nil, nil
}

func testMemoryConnPair(t *testing.T) (*Conn, *Conn, *memoryPacketLink) {
	t.Helper()
	link := newMemoryPacketLink()
	clientPC := link.clientConn()
	serverPC := link.serverConn()
	client := newConn(clientPC, serverPC.LocalAddr(), ListenConfig{}, nil)
	server := newConn(serverPC, clientPC.LocalAddr(), ListenConfig{}, nil)
	client.connectionNumber = 1
	server.connectionNumber = 1
	client.state.Store(uint32(ConnectionStateConnected))
	server.state.Store(uint32(ConnectionStateConnected))
	go client.readLoop(nil)
	go server.readLoop(nil)
	t.Cleanup(func() {
		client.closeLocal(ErrConnClosed)
		server.closeLocal(ErrConnClosed)
	})
	return client, server, link
}

func testMemoryConnPairOnly(t *testing.T) (*Conn, *Conn) {
	t.Helper()
	client, server, _ := testMemoryConnPair(t)
	return client, server
}

type memoryPacketLink struct {
	client *memoryPacketConn
	server *memoryPacketConn

	mu                            sync.Mutex
	dropClientToServerCount       int
	dropEveryClientToServerN      int
	dropEveryClientToServerLimit  int
	clientToServerSendCount       int
	randomClientToServerRand      *rand.Rand
	randomClientToServerLimit     int
	randomClientToServerCount     int
	randomClientToServerDrop      int
	randomClientToServerDuplicate int
	randomClientToServerReorder   int
	reorderClientToServerCount    int
	duplicateClientToServerCount  int
	delayClientToServerSchedule   []time.Duration
	delayedClientToServer         []memoryDatagram
}

func newMemoryPacketLink() *memoryPacketLink {
	link := &memoryPacketLink{}
	link.client = &memoryPacketConn{
		link:   link,
		local:  &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 10001},
		recv:   make(chan memoryDatagram, 128),
		closed: make(chan struct{}),
	}
	link.server = &memoryPacketConn{
		link:   link,
		local:  &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 10002},
		recv:   make(chan memoryDatagram, 128),
		closed: make(chan struct{}),
	}
	return link
}

func (l *memoryPacketLink) clientConn() net.PacketConn {
	return l.client
}

func (l *memoryPacketLink) serverConn() net.PacketConn {
	return l.server
}

func (l *memoryPacketLink) dropClientToServer(n int) {
	l.mu.Lock()
	l.dropClientToServerCount += n
	l.mu.Unlock()
}

func (l *memoryPacketLink) dropEveryNthClientToServer(n, limit int) {
	l.mu.Lock()
	l.dropEveryClientToServerN = n
	l.dropEveryClientToServerLimit = limit
	l.clientToServerSendCount = 0
	l.mu.Unlock()
}

func (l *memoryPacketLink) impairClientToServerRandom(seed int64, limit, dropPermille, duplicatePermille, reorderPermille int) {
	l.mu.Lock()
	l.randomClientToServerRand = rand.New(rand.NewSource(seed))
	l.randomClientToServerLimit = limit
	l.randomClientToServerCount = 0
	l.randomClientToServerDrop = dropPermille
	l.randomClientToServerDuplicate = duplicatePermille
	l.randomClientToServerReorder = reorderPermille
	l.mu.Unlock()
}

func (l *memoryPacketLink) reorderNextClientToServer(n int) {
	l.mu.Lock()
	l.reorderClientToServerCount += n
	l.mu.Unlock()
}

func (l *memoryPacketLink) duplicateNextClientToServer(n int) {
	l.mu.Lock()
	l.duplicateClientToServerCount += n
	l.mu.Unlock()
}

func (l *memoryPacketLink) delayClientToServer(delays ...time.Duration) {
	l.mu.Lock()
	l.delayClientToServerSchedule = append(l.delayClientToServerSchedule, delays...)
	l.mu.Unlock()
}

func (l *memoryPacketLink) send(from *memoryPacketConn, data []byte) (int, error) {
	l.mu.Lock()
	if from == l.client {
		l.clientToServerSendCount++
		if l.dropEveryClientToServerN > 0 &&
			l.clientToServerSendCount <= l.dropEveryClientToServerLimit &&
			l.clientToServerSendCount%l.dropEveryClientToServerN == 0 {
			l.mu.Unlock()
			return len(data), nil
		}
	}
	if from == l.client && l.randomClientToServerRand != nil && l.randomClientToServerCount < l.randomClientToServerLimit {
		l.randomClientToServerCount++
		roll := l.randomClientToServerRand.Intn(1000)
		if roll < l.randomClientToServerDrop {
			l.mu.Unlock()
			return len(data), nil
		}
		roll -= l.randomClientToServerDrop
		if roll < l.randomClientToServerReorder {
			datagram := memoryDatagram{data: append([]byte(nil), data...), addr: from.local}
			l.mu.Unlock()
			go func() {
				time.Sleep(5 * time.Millisecond)
				_ = l.enqueue(l.server, datagram)
			}()
			return len(data), nil
		}
		roll -= l.randomClientToServerReorder
		if roll < l.randomClientToServerDuplicate {
			l.duplicateClientToServerCount++
		}
	}
	if from == l.client && len(l.delayClientToServerSchedule) > 0 {
		delay := l.delayClientToServerSchedule[0]
		l.delayClientToServerSchedule = l.delayClientToServerSchedule[1:]
		datagram := memoryDatagram{data: append([]byte(nil), data...), addr: from.local}
		l.mu.Unlock()
		if delay <= 0 {
			return len(data), l.enqueue(l.server, datagram)
		}
		go func() {
			time.Sleep(delay)
			_ = l.enqueue(l.server, datagram)
		}()
		return len(data), nil
	}
	if from == l.client && l.dropClientToServerCount > 0 {
		l.dropClientToServerCount--
		l.mu.Unlock()
		return len(data), nil
	}
	if from == l.client && l.reorderClientToServerCount > 0 {
		l.reorderClientToServerCount--
		l.delayedClientToServer = append(l.delayedClientToServer, memoryDatagram{data: append([]byte(nil), data...), addr: from.local})
		l.mu.Unlock()
		return len(data), nil
	}
	duplicate := from == l.client && l.duplicateClientToServerCount > 0
	if duplicate {
		l.duplicateClientToServerCount--
	}
	delayed := l.delayedClientToServer
	l.delayedClientToServer = nil
	l.mu.Unlock()

	to := l.client
	if from == l.client {
		to = l.server
	}
	if err := l.enqueue(to, memoryDatagram{data: append([]byte(nil), data...), addr: from.local}); err != nil {
		return 0, err
	}
	if duplicate {
		if err := l.enqueue(to, memoryDatagram{data: append([]byte(nil), data...), addr: from.local}); err != nil {
			return 0, err
		}
	}
	for _, datagram := range delayed {
		if err := l.enqueue(to, datagram); err != nil {
			return 0, err
		}
	}
	return len(data), nil
}

func (l *memoryPacketLink) enqueue(to *memoryPacketConn, datagram memoryDatagram) error {
	select {
	case to.recv <- datagram:
		return nil
	case <-to.closed:
		return net.ErrClosed
	}
}

type memoryDatagram struct {
	data []byte
	addr net.Addr
}

type discardOwner struct{}

func (discardOwner) writePacket([]byte, net.Addr) error {
	return nil
}

type captureOwner struct {
	packets chan []byte
}

func newCaptureOwner() *captureOwner {
	return &captureOwner{packets: make(chan []byte, 8)}
}

func (o *captureOwner) writePacket(data []byte, _ net.Addr) error {
	o.packets <- append([]byte(nil), data...)
	return nil
}

type memoryPacketConn struct {
	link  *memoryPacketLink
	local net.Addr
	recv  chan memoryDatagram

	mu           sync.Mutex
	readDeadline time.Time
	closed       chan struct{}
	once         sync.Once
}

func (c *memoryPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	timer := c.readTimer()
	select {
	case d := <-c.recv:
		return copy(p, d.data), d.addr, nil
	case <-timer:
		return 0, nil, osErrDeadlineExceeded{}
	case <-c.closed:
		return 0, nil, net.ErrClosed
	}
}

func (c *memoryPacketConn) WriteTo(p []byte, _ net.Addr) (int, error) {
	return c.link.send(c, p)
}

func (c *memoryPacketConn) Close() error {
	c.once.Do(func() {
		close(c.closed)
	})
	return nil
}

func (c *memoryPacketConn) LocalAddr() net.Addr {
	return c.local
}

func (c *memoryPacketConn) SetDeadline(t time.Time) error {
	return c.SetReadDeadline(t)
}

func (c *memoryPacketConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	c.mu.Unlock()
	return nil
}

func (c *memoryPacketConn) SetWriteDeadline(time.Time) error {
	return nil
}

func (c *memoryPacketConn) readTimer() <-chan time.Time {
	c.mu.Lock()
	deadline := c.readDeadline
	c.mu.Unlock()
	if deadline.IsZero() {
		return nil
	}
	d := time.Until(deadline)
	if d <= 0 {
		ch := make(chan time.Time)
		close(ch)
		return ch
	}
	return time.After(d)
}

var _ net.Listener = (*Listener)(nil)
var _ io.Reader = (*Conn)(nil)
