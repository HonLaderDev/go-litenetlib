package litenetlib

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/RedLaderDev/go-litenetlib/internal/protocol"
)

type owner interface {
	writePacket(data []byte, addr net.Addr) error
}

// Conn is a LiteNetLib peer connection that implements net.Conn.
//
// The default Read and Write methods use ReliableOrdered delivery on channel 0.
// Use ReadPacketEvent and WriteDelivery when LiteNetLib delivery metadata matters.
type Conn struct {
	pc    net.PacketConn
	raddr net.Addr
	conf  ListenConfig
	own   owner

	ctx    context.Context
	cancel context.CancelCauseFunc
	once   sync.Once

	connected chan struct{}
	state     atomic.Uint32

	localID          int32
	remoteID         int32
	connectTime      int64
	connectionNumber byte
	mtu              int
	connectData      []byte

	writeMu sync.Mutex
	seq     atomic.Uint32
	fragID  atomic.Uint32
	pingSeq atomic.Uint32
	pingMu  sync.Mutex

	channelsMu sync.Mutex
	channels   map[byte]*channelState

	readCh  chan PacketEvent
	errCh   chan error
	delivCh chan DeliveryEvent

	disconnectMu   sync.Mutex
	disconnectInfo DisconnectInfo

	fragmentsMu sync.Mutex
	fragments   map[uint16]*incomingFragments

	deadlineMu    sync.Mutex
	readDeadline  time.Time
	writeDeadline time.Time
	lastPing      time.Time

	Statistics Statistics
}

type incomingFragments struct {
	total    uint16
	method   DeliveryMethod
	channel  byte
	parts    [][]byte
	received int
	size     int
}

type pendingPacket struct {
	data          []byte
	sent          time.Time
	deliveryGroup uint16
	userData      any
	deliver       bool
}

type pendingDeliveryGroup struct {
	remaining int
	userData  any
}

type deliveryMetadata struct {
	enabled  bool
	group    uint16
	userData any
}

type channelState struct {
	mu     sync.Mutex
	id     byte
	method DeliveryMethod

	localSeq  uint16
	remoteSeq uint16

	localWindowStart  uint16
	remoteWindowStart uint16
	remoteOrderSeq    uint16
	pending           map[uint16]*pendingPacket
	received          map[uint16]protocol.Packet
	earlyReceived     map[uint16]bool

	ackBits  []byte
	mustAck  bool
	lastSent []byte
	lastSeq  uint16

	deliveryGroups map[uint16]*pendingDeliveryGroup
	nextDeliveryID uint16
}

const ackBytes = (DefaultWindowSize-1)/8 + 2

func newConn(pc net.PacketConn, raddr net.Addr, conf ListenConfig, own owner) *Conn {
	ctx, cancel := context.WithCancelCause(context.Background())
	mtu := InitialMTU
	if conf.ExtraPacketLayer != nil {
		mtu -= conf.ExtraPacketLayer.ExtraPacketSize()
	}
	if mtu < protocol.FragmentedHeaderTotalSize {
		mtu = protocol.FragmentedHeaderTotalSize
	}
	c := &Conn{
		pc:        pc,
		raddr:     raddr,
		conf:      conf,
		own:       own,
		ctx:       ctx,
		cancel:    cancel,
		mtu:       mtu,
		connected: make(chan struct{}),
		readCh:    make(chan PacketEvent, 128),
		errCh:     make(chan error, 1),
		delivCh:   make(chan DeliveryEvent, 128),
		channels:  make(map[byte]*channelState),
		fragments: make(map[uint16]*incomingFragments),
	}
	if own != nil {
		close(c.connected)
	}
	go c.tick()
	return c
}

// Read reads the next application payload into b.
//
// Delivery metadata is discarded. Use ReadPacketEvent to inspect the delivery method,
// channel, or remote address attached to the payload.
func (c *Conn) Read(b []byte) (int, error) {
	p, err := c.ReadPacket()
	if err != nil {
		return 0, err
	}
	if len(b) < len(p) {
		return 0, c.error(ErrBufferTooSmall, "read")
	}
	return copy(b, p), nil
}

// ReadPacket reads the next application payload.
func (c *Conn) ReadPacket() ([]byte, error) {
	p, err := c.ReadPacketEvent()
	if err != nil {
		return nil, err
	}
	return p.Data, nil
}

// ReadPacketEvent reads the next application packet with LiteNetLib metadata.
func (c *Conn) ReadPacketEvent() (PacketEvent, error) {
	timer, stop := c.readDeadlineTimer()
	if stop != nil {
		defer stop()
	}
	select {
	case p := <-c.readCh:
		return p, nil
	case err := <-c.errCh:
		return PacketEvent{}, c.error(err, "read")
	case <-timer:
		return PacketEvent{}, c.error(osErrDeadlineExceeded{}, "read")
	case <-c.ctx.Done():
		return PacketEvent{}, c.error(context.Cause(c.ctx), "read")
	}
}

// Write sends b using ReliableOrdered delivery on channel 0.
func (c *Conn) Write(b []byte) (int, error) {
	return c.WriteDelivery(b, ReliableOrdered, 0)
}

// WritePacket sends b using ReliableOrdered delivery on channel 0.
func (c *Conn) WritePacket(b []byte) (int, error) {
	return c.Write(b)
}

// WritePacketEvent sends p using its delivery metadata.
func (c *Conn) WritePacketEvent(p PacketEvent) (int, error) {
	return c.WriteDelivery(p.Data, p.DeliveryMethod, p.Channel)
}

// ConnectData returns a copy of the LiteNetLib connect request data.
func (c *Conn) ConnectData() []byte {
	return append([]byte(nil), c.connectData...)
}

// WriteDelivery sends b with the requested LiteNetLib delivery method.
func (c *Conn) WriteDelivery(b []byte, method DeliveryMethod, channel byte) (int, error) {
	return c.writeDelivery(b, method, channel, nil, false)
}

// WriteDeliveryEvent sends b and emits a DeliveryEvent after local ACK receipt.
//
// Delivery events are currently supported for ReliableOrdered and
// ReliableUnordered packets.
func (c *Conn) WriteDeliveryEvent(b []byte, method DeliveryMethod, channel byte, userData any) (int, error) {
	if method != ReliableOrdered && method != ReliableUnordered {
		return 0, c.error(ErrNotSupported, "write")
	}
	return c.writeDelivery(b, method, channel, userData, true)
}

// DeliveryEvents returns the channel of local reliable delivery confirmations.
func (c *Conn) DeliveryEvents() <-chan DeliveryEvent {
	return c.delivCh
}

func (c *Conn) writeDelivery(b []byte, method DeliveryMethod, channel byte, userData any, deliveryEvent bool) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	if method == Unreliable && len(b) > MaxUnreliableDataSize {
		return 0, c.error(ErrTooBigPacket, "write")
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	fragments, err := c.splitPayload(b, method)
	if err != nil {
		return 0, c.error(err, "write")
	}
	fragmentID := uint16(c.fragID.Add(1))
	var deliveryGroup uint16
	if deliveryEvent {
		st := c.getChannelState(channel*4+byte(method), method)
		st.mu.Lock()
		deliveryGroup = st.nextDeliveryID
		st.nextDeliveryID++
		st.deliveryGroups[deliveryGroup] = &pendingDeliveryGroup{remaining: len(fragments), userData: userData}
		st.mu.Unlock()
	}
	for i, fragment := range fragments {
		fragmented := len(fragments) > 1
		p := c.makeDataPacket(fragment, method, channel, fragmented)
		if fragmented {
			p.MarkFragmented()
			p.SetFragmentID(fragmentID)
			p.SetFragmentPart(uint16(i))
			p.SetFragmentsTotal(uint16(len(fragments)))
		}
		if err := c.prepareOutgoingReliable(p, method, deliveryMetadata{
			enabled:  deliveryEvent,
			group:    deliveryGroup,
			userData: userData,
		}); err != nil {
			return 0, c.error(err, "write")
		}
		if err := c.writeRaw(p.Data); err != nil {
			return 0, c.error(err, "write")
		}
		c.Statistics.PacketsSent++
		c.Statistics.BytesSent += uint64(len(p.Data))
	}
	return len(b), nil
}

// WriteMerged sends multiple payloads in one LiteNetLib ReliableMerged packet.
//
// LiteNetLib only defines merged reliable traffic for reliable ordered and
// reliable unordered channel methods.
func (c *Conn) WriteMerged(payloads [][]byte, method DeliveryMethod, channel byte) (int, error) {
	if len(payloads) == 0 {
		return 0, nil
	}
	if method != ReliableOrdered && method != ReliableUnordered {
		return 0, c.error(ErrNotSupported, "write")
	}
	size := 0
	for _, payload := range payloads {
		if len(payload) == 0 {
			continue
		}
		if len(payload) > MaxPacketSize-FragmentedHeaderTotalSize {
			return 0, c.error(ErrTooBigPacket, "write")
		}
		size += 2 + len(payload)
		if size > MaxPacketSize-ChanneledHeaderSize {
			return 0, c.error(ErrTooBigPacket, "write")
		}
	}
	if size == 0 {
		return 0, nil
	}

	p := protocol.NewPacket(protocol.PropertyReliableMerged, size)
	p.SetConnectionNumber(c.connectionNumber)
	p.SetChannelID(channel*4 + byte(method))
	pos := protocol.ChanneledHeaderSize
	written := 0
	for _, payload := range payloads {
		if len(payload) == 0 {
			continue
		}
		binary.LittleEndian.PutUint16(p.Data[pos:], uint16(len(payload)))
		pos += 2
		copy(p.Data[pos:], payload)
		pos += len(payload)
		written += len(payload)
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := c.prepareOutgoingReliable(p, method, deliveryMetadata{}); err != nil {
		return 0, c.error(err, "write")
	}
	if err := c.writeRaw(p.Data); err != nil {
		return 0, c.error(err, "write")
	}
	c.Statistics.PacketsSent++
	c.Statistics.BytesSent += uint64(len(p.Data))
	return written, nil
}

func (c *Conn) makeDataPacket(data []byte, method DeliveryMethod, channel byte, fragmented bool) protocol.Packet {
	if method == Unreliable {
		p := protocol.NewPacket(protocol.PropertyUnreliable, len(data))
		copy(p.Data[p.HeaderSize():], data)
		p.SetConnectionNumber(c.connectionNumber)
		return p
	}
	header := protocol.ChanneledHeaderSize
	if fragmented {
		header = protocol.FragmentedHeaderTotalSize
	}
	p := protocol.NewPacket(protocol.PropertyChanneled, len(data)+header-protocol.ChanneledHeaderSize)
	p.SetConnectionNumber(c.connectionNumber)
	p.SetChannelID(channel*4 + byte(method))
	copy(p.Data[header:], data)
	return p
}

func (c *Conn) prepareOutgoingReliable(p protocol.Packet, method DeliveryMethod, delivery deliveryMetadata) error {
	if !method.channeled() {
		return nil
	}
	st := c.getChannelState(p.ChannelID(), method)
	if method == ReliableUnordered || method == ReliableOrdered {
		if err := c.waitReliableWindow(st); err != nil {
			return err
		}
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if method == Sequenced || method == ReliableSequenced {
		st.localSeq = (st.localSeq + 1) % MaxSequence
		p.SetSequence(st.localSeq)
		if method == ReliableSequenced {
			st.lastSeq = st.localSeq
			st.lastSent = append(st.lastSent[:0], p.Data...)
		}
		return nil
	}
	p.SetSequence(st.localSeq)
	if method == ReliableUnordered || method == ReliableOrdered {
		st.pending[st.localSeq] = &pendingPacket{
			data:          append([]byte(nil), p.Data...),
			sent:          time.Now(),
			deliveryGroup: delivery.group,
			userData:      delivery.userData,
			deliver:       delivery.enabled,
		}
	}
	st.localSeq = (st.localSeq + 1) % MaxSequence
	return nil
}

func (c *Conn) waitReliableWindow(st *channelState) error {
	timer, stop := c.writeDeadlineTimer()
	if stop != nil {
		defer stop()
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		st.mu.Lock()
		windowUsed := relativeSequenceNumber(int(st.localSeq), int(st.localWindowStart))
		available := windowUsed >= 0 && windowUsed < DefaultWindowSize
		st.mu.Unlock()
		if available {
			return nil
		}
		select {
		case <-ticker.C:
		case <-timer:
			return osErrDeadlineExceeded{}
		case <-c.ctx.Done():
			return context.Cause(c.ctx)
		}
	}
}

func (c *Conn) splitPayload(b []byte, method DeliveryMethod) ([][]byte, error) {
	header := HeaderSize
	if method.channeled() {
		header = ChanneledHeaderSize
	}
	maxSize := c.mtu - header
	if len(b) <= maxSize {
		return [][]byte{b}, nil
	}
	if method == Unreliable || method == ReliableSequenced {
		return nil, ErrTooBigPacket
	}
	maxSize = c.mtu - FragmentedHeaderTotalSize
	if maxSize <= 0 {
		return nil, ErrTooBigPacket
	}
	count := (len(b) + maxSize - 1) / maxSize
	if count > 0xffff {
		return nil, ErrTooBigPacket
	}
	out := make([][]byte, 0, count)
	for len(b) > 0 {
		n := min(len(b), maxSize)
		out = append(out, b[:n])
		b = b[n:]
	}
	return out, nil
}

func (c *Conn) handleDatagram(data []byte) {
	if c.conf.ExtraPacketLayer != nil {
		var ok bool
		data, ok = c.conf.ExtraPacketLayer.ProcessInboundPacket(c.raddr, data)
		if !ok {
			return
		}
	}
	p := protocol.Wrap(data)
	if !p.Verify() {
		return
	}
	c.handlePacket(p)
}

func (c *Conn) handlePacket(p protocol.Packet) {
	switch p.Property() {
	case protocol.PropertyConnectAccept:
		accept, err := protocol.ParseConnectAccept(p)
		if err != nil || accept.ConnectionTime != c.connectTime {
			c.signalErr(ErrInvalidPacket)
			return
		}
		c.connectionNumber = accept.ConnectionNumber
		c.remoteID = accept.PeerID
		c.state.Store(uint32(ConnectionStateConnected))
		select {
		case <-c.connected:
		default:
			close(c.connected)
		}
	case protocol.PropertyDisconnect:
		c.handleDisconnect(p)
	case protocol.PropertyShutdownOK:
		c.closeLocal(ErrConnClosed)
	case protocol.PropertyPing:
		pong := protocol.NewPacket(protocol.PropertyPong, 0)
		pong.SetConnectionNumber(c.connectionNumber)
		pong.SetSequence(p.Sequence())
		binary.LittleEndian.PutUint64(pong.Data[3:], uint64(nowTicks()))
		_ = c.writeRaw(pong.Data)
	case protocol.PropertyPong:
	case protocol.PropertyAck:
		c.handleAck(p)
	case protocol.PropertyUnreliable, protocol.PropertyChanneled, protocol.PropertyReliableMerged:
		c.handleDataPacket(p)
	case protocol.PropertyMerged:
		c.handleMerged(p)
	case protocol.PropertyPeerNotFound:
		c.handlePeerNotFound(p)
	case protocol.PropertyInvalidProtocol:
		c.setDisconnectInfo(DisconnectInfo{Reason: DisconnectReasonInvalidProtocol, Err: ErrInvalidProtocol})
		c.closeLocal(ErrInvalidProtocol)
	}
}

func (c *Conn) handlePeerNotFound(p protocol.Packet) {
	if c.State() == ConnectionStateConnected && p.Size == protocol.HeaderSize {
		recover := protocol.MakePeerNotFoundNetworkChanged(c.connectTime, c.connectionNumber, c.remoteID)
		_ = c.writeRaw(recover.Data)
		return
	}
	c.setDisconnectInfo(DisconnectInfo{Reason: DisconnectReasonPeerNotFound, Err: ErrPeerNotFound})
	c.closeLocal(ErrPeerNotFound)
}

func (c *Conn) handleDisconnect(p protocol.Packet) {
	disconnect, err := protocol.ParseDisconnect(p)
	if err != nil {
		return
	}
	if disconnect.ConnectionTime != c.connectTime || disconnect.ConnectionNumber != c.connectionNumber {
		return
	}
	reason := DisconnectReasonRemoteConnectionClose
	cause := ErrConnClosed
	if c.State() == ConnectionStateOutgoing {
		reason = DisconnectReasonConnectionRejected
		cause = ErrConnectionRejected
	}
	c.setDisconnectInfo(DisconnectInfo{
		Reason: reason,
		Data:   disconnect.Data,
		Err:    cause,
	})
	ok := protocol.NewPacket(protocol.PropertyShutdownOK, 0)
	_ = c.writeRaw(ok.Data)
	c.closeLocal(cause)
}

func (c *Conn) handleMerged(p protocol.Packet) {
	pos := protocol.HeaderSize
	for pos+2 <= p.Size {
		size := int(binary.LittleEndian.Uint16(p.Data[pos:]))
		pos += 2
		if size == 0 || pos+size > p.Size {
			return
		}
		merged := protocol.Wrap(p.Data[pos : pos+size])
		pos += size
		if !merged.Verify() {
			return
		}
		c.handlePacket(merged)
	}
}

func (c *Conn) handleDataPacket(p protocol.Packet) {
	method := Unreliable
	channel := byte(0)
	header := p.HeaderSize()
	if p.Property() == protocol.PropertyChanneled || p.Property() == protocol.PropertyReliableMerged {
		channelID := p.ChannelID()
		method = DeliveryMethod(channelID % 4)
		channel = channelID / 4
		if !c.processChanneled(p, method) {
			c.flushChannelAck(channelID, method)
			return
		}
		c.flushChannelAck(channelID, method)
	}
	if method == ReliableOrdered {
		st := c.getChannelState(p.ChannelID(), method)
		c.flushOrdered(st, method, channel)
		return
	}
	if p.Property() == protocol.PropertyReliableMerged {
		c.deliverReliableMerged(p, method, channel)
		return
	}
	c.deliverPacket(p, method, channel, header)
}

func (c *Conn) deliverReliableMerged(p protocol.Packet, method DeliveryMethod, channel byte) {
	pos := protocol.ChanneledHeaderSize
	for pos+2 <= p.Size {
		size := int(binary.LittleEndian.Uint16(p.Data[pos:]))
		pos += 2
		if size == 0 || pos+size > p.Size {
			return
		}
		data := append([]byte(nil), p.Data[pos:pos+size]...)
		pos += size
		c.enqueue(PacketEvent{Data: data, DeliveryMethod: method, Channel: channel, RemoteAddr: c.raddr})
	}
}

func (c *Conn) processChanneled(p protocol.Packet, method DeliveryMethod) bool {
	st := c.getChannelState(p.ChannelID(), method)
	switch method {
	case ReliableUnordered:
		return c.processReliableUnordered(st, p)
	case ReliableOrdered:
		return c.processReliableOrdered(st, p)
	case Sequenced:
		return processSequenced(st, p)
	case ReliableSequenced:
		ok := processReliableSequenced(st, p)
		return ok
	default:
		return true
	}
}

func processReliableSequenced(st *channelState, p protocol.Packet) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	seq := p.Sequence()
	if seq >= MaxSequence {
		return false
	}
	rel := relativeSequenceNumber(int(seq), int(st.remoteSeq))
	ok := rel > 0
	if ok {
		st.remoteSeq = seq
	}
	st.mustAck = true
	return ok
}

func (c *Conn) processReliableUnordered(st *channelState, p protocol.Packet) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	seq := p.Sequence()
	rel := relativeSequenceNumber(int(seq), int(st.remoteWindowStart))
	if !st.advanceRemoteWindow(rel) {
		return false
	}
	if st.earlyReceived[seq] {
		st.mustAck = true
		return false
	}
	st.earlyReceived[seq] = true
	st.markAck(seq)
	st.mustAck = true
	return true
}

func (c *Conn) processReliableOrdered(st *channelState, p protocol.Packet) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	seq := p.Sequence()
	relWindow := relativeSequenceNumber(int(seq), int(st.remoteWindowStart))
	if !st.advanceRemoteWindow(relWindow) {
		return false
	}
	relOrder := relativeSequenceNumber(int(seq), int(st.remoteOrderSeq))
	if relOrder > DefaultWindowSize {
		return false
	}
	if st.ackBitMarked(seq) {
		st.mustAck = true
		return false
	}
	if _, exists := st.received[seq]; exists {
		st.mustAck = true
		return false
	}
	st.received[seq] = protocol.Packet{Data: append([]byte(nil), p.Data...), Size: p.Size}
	st.markAck(seq)
	st.mustAck = true
	if seq != st.remoteOrderSeq {
		return false
	}
	return true
}

func (c *Conn) flushOrdered(st *channelState, method DeliveryMethod, channel byte) {
	st.mu.Lock()
	defer st.mu.Unlock()
	for {
		p, ok := st.received[st.remoteOrderSeq]
		if !ok {
			return
		}
		delete(st.received, st.remoteOrderSeq)
		st.remoteOrderSeq = (st.remoteOrderSeq + 1) % MaxSequence
		if p.Property() == protocol.PropertyReliableMerged {
			c.deliverReliableMerged(p, method, channel)
		} else {
			c.deliverPacket(p, method, channel, p.HeaderSize())
		}
	}
}

func (c *Conn) deliverPacket(p protocol.Packet, method DeliveryMethod, channel byte, header int) {
	if p.IsFragmented() {
		header += protocol.FragmentHeaderSize
		c.handleFragment(p, method, channel, header)
		return
	}
	data := append([]byte(nil), p.Data[header:p.Size]...)
	c.enqueue(PacketEvent{Data: data, DeliveryMethod: method, Channel: channel, RemoteAddr: c.raddr})
}

func processSequenced(st *channelState, p protocol.Packet) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	seq := p.Sequence()
	if seq >= MaxSequence {
		return false
	}
	rel := relativeSequenceNumber(int(seq), int(st.remoteSeq))
	if rel <= 0 {
		return false
	}
	st.remoteSeq = seq
	return true
}

func (c *Conn) handleAck(p protocol.Packet) {
	if p.Size < protocol.ChanneledHeaderSize {
		return
	}
	channelID := p.ChannelID()
	method := DeliveryMethod(channelID % 4)
	if method != ReliableUnordered && method != ReliableOrdered && method != ReliableSequenced {
		return
	}
	st := c.getChannelState(channelID, method)
	st.mu.Lock()
	defer st.mu.Unlock()
	if method == ReliableSequenced {
		if st.lastSent != nil && p.Sequence() == st.lastSeq {
			st.lastSent = nil
		}
		return
	}
	if p.Size != protocol.ChanneledHeaderSize+ackBytes {
		return
	}
	ackStart := p.Sequence()
	for seq, pending := range st.pending {
		rel := relativeSequenceNumber(int(seq), int(ackStart))
		if rel < 0 {
			delete(st.pending, seq)
			c.markDelivered(st, pending)
			if seq == st.localWindowStart {
				for {
					if _, ok := st.pending[st.localWindowStart]; ok {
						break
					}
					if st.localWindowStart == st.localSeq {
						break
					}
					st.localWindowStart = (st.localWindowStart + 1) % MaxSequence
				}
			}
			continue
		}
		if rel >= DefaultWindowSize {
			continue
		}
		ackIdx := int(seq) % DefaultWindowSize
		ackByte := protocol.ChanneledHeaderSize + ackIdx/8
		ackBit := ackIdx % 8
		if p.Data[ackByte]&(1<<ackBit) == 0 {
			_ = pending
			continue
		}
		delete(st.pending, seq)
		c.markDelivered(st, pending)
		if seq == st.localWindowStart {
			for {
				if _, ok := st.pending[st.localWindowStart]; ok {
					break
				}
				if st.localWindowStart == st.localSeq {
					break
				}
				st.localWindowStart = (st.localWindowStart + 1) % MaxSequence
			}
		}
	}
}

func (c *Conn) markDelivered(st *channelState, pending *pendingPacket) {
	if pending == nil || !pending.deliver {
		return
	}
	userData := pending.userData
	if group := st.deliveryGroups[pending.deliveryGroup]; group != nil {
		group.remaining--
		userData = group.userData
		if group.remaining > 0 {
			return
		}
		delete(st.deliveryGroups, pending.deliveryGroup)
	}
	select {
	case c.delivCh <- DeliveryEvent{UserData: userData}:
	case <-c.ctx.Done():
	default:
	}
}

func (c *Conn) getChannelState(id byte, method DeliveryMethod) *channelState {
	c.channelsMu.Lock()
	defer c.channelsMu.Unlock()
	st := c.channels[id]
	if st != nil {
		return st
	}
	st = &channelState{
		id:             id,
		method:         method,
		pending:        make(map[uint16]*pendingPacket),
		received:       make(map[uint16]protocol.Packet),
		earlyReceived:  make(map[uint16]bool),
		ackBits:        make([]byte, ackBytes),
		deliveryGroups: make(map[uint16]*pendingDeliveryGroup),
	}
	c.channels[id] = st
	return st
}

func (st *channelState) markAck(seq uint16) {
	rel := relativeSequenceNumber(int(seq), int(st.remoteWindowStart))
	if rel < 0 || rel >= DefaultWindowSize {
		return
	}
	ackIdx := int(seq) % DefaultWindowSize
	ackByte := ackIdx / 8
	ackBit := ackIdx % 8
	st.ackBits[ackByte] |= 1 << ackBit
}

func (st *channelState) ackBitMarked(seq uint16) bool {
	rel := relativeSequenceNumber(int(seq), int(st.remoteWindowStart))
	if rel < 0 || rel >= DefaultWindowSize {
		return false
	}
	ackIdx := int(seq) % DefaultWindowSize
	ackByte := ackIdx / 8
	ackBit := ackIdx % 8
	return st.ackBits[ackByte]&(1<<ackBit) != 0
}

func (st *channelState) advanceRemoteWindow(rel int) bool {
	if rel < 0 || rel >= DefaultWindowSize*2 {
		return false
	}
	if rel < DefaultWindowSize {
		return true
	}
	newWindowStart := uint16((int(st.remoteWindowStart) + rel - DefaultWindowSize + 1) % MaxSequence)
	for st.remoteWindowStart != newWindowStart {
		ackIdx := int(st.remoteWindowStart) % DefaultWindowSize
		st.ackBits[ackIdx/8] &^= 1 << (ackIdx % 8)
		delete(st.earlyReceived, st.remoteWindowStart)
		delete(st.received, st.remoteWindowStart)
		st.remoteWindowStart = (st.remoteWindowStart + 1) % MaxSequence
	}
	return true
}

func (st *channelState) makeAckPacket() protocol.Packet {
	if st.method == ReliableSequenced {
		p := protocol.NewPacket(protocol.PropertyAck, 0)
		p.SetSequence(st.remoteSeq)
		p.SetChannelID(st.id)
		st.mustAck = false
		return p
	}
	p := protocol.NewPacket(protocol.PropertyAck, len(st.ackBits))
	p.SetSequence(st.remoteWindowStart)
	p.SetChannelID(st.id)
	copy(p.Data[protocol.ChanneledHeaderSize:], st.ackBits)
	st.mustAck = false
	return p
}

func relativeSequenceNumber(number, expected int) int {
	if number-expected > HalfMaxSequence {
		return number - expected - MaxSequence
	}
	if number-expected < -HalfMaxSequence {
		return number - expected + MaxSequence
	}
	return number - expected
}

func (c *Conn) handleFragment(p protocol.Packet, method DeliveryMethod, channel byte, header int) {
	id := p.FragmentID()
	part := p.FragmentPart()
	total := p.FragmentsTotal()
	if total == 0 || part >= total || p.Size < header {
		return
	}
	c.fragmentsMu.Lock()
	defer c.fragmentsMu.Unlock()
	f := c.fragments[id]
	if f == nil {
		f = &incomingFragments{
			total:   total,
			method:  method,
			channel: channel,
			parts:   make([][]byte, total),
		}
		c.fragments[id] = f
	}
	if f.total != total || f.parts[part] != nil {
		return
	}
	payload := append([]byte(nil), p.Data[header:p.Size]...)
	f.parts[part] = payload
	f.received++
	f.size += len(payload)
	if f.received != int(total) {
		return
	}
	data := make([]byte, 0, f.size)
	for _, part := range f.parts {
		if part == nil {
			return
		}
		data = append(data, part...)
	}
	delete(c.fragments, id)
	c.enqueue(PacketEvent{Data: data, DeliveryMethod: method, Channel: channel, RemoteAddr: c.raddr})
}

func (c *Conn) enqueue(p PacketEvent) {
	c.Statistics.PacketsReceived++
	c.Statistics.BytesReceived += uint64(len(p.Data))
	select {
	case c.readCh <- p:
	case <-c.ctx.Done():
	}
}

func (c *Conn) tick() {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			c.flushChannels()
			c.flushPing()
		case <-c.ctx.Done():
			return
		}
	}
}

func (c *Conn) flushPing() {
	if c.State() != ConnectionStateConnected {
		return
	}
	now := time.Now()
	c.pingMu.Lock()
	if now.Sub(c.lastPing) < time.Second {
		c.pingMu.Unlock()
		return
	}
	c.lastPing = now
	seq := uint16(c.pingSeq.Add(1))
	c.pingMu.Unlock()

	p := protocol.NewPacket(protocol.PropertyPing, 0)
	p.SetConnectionNumber(c.connectionNumber)
	p.SetSequence(seq)
	_ = c.writeRaw(p.Data)
}

func (c *Conn) flushChannels() {
	now := time.Now()
	resendDelay := 100 * time.Millisecond
	c.channelsMu.Lock()
	states := make([]*channelState, 0, len(c.channels))
	for _, st := range c.channels {
		states = append(states, st)
	}
	c.channelsMu.Unlock()

	for _, st := range states {
		var outbound [][]byte
		st.mu.Lock()
		if st.mustAck {
			ack := st.makeAckPacket()
			ack.SetConnectionNumber(c.connectionNumber)
			outbound = append(outbound, ack.Data)
		}
		for _, pending := range st.pending {
			if now.Sub(pending.sent) >= resendDelay {
				pending.sent = now
				outbound = append(outbound, append([]byte(nil), pending.data...))
			}
		}
		if st.method == ReliableSequenced && st.lastSent != nil {
			// LiteNetLib resends the last reliable sequenced packet until it is ACKed.
			outbound = append(outbound, append([]byte(nil), st.lastSent...))
		}
		st.mu.Unlock()

		for _, data := range outbound {
			_ = c.writeRaw(data)
		}
	}
}

func (c *Conn) flushChannelAck(channelID byte, method DeliveryMethod) {
	st := c.getChannelState(channelID, method)
	st.mu.Lock()
	if !st.mustAck {
		st.mu.Unlock()
		return
	}
	ack := st.makeAckPacket()
	ack.SetConnectionNumber(c.connectionNumber)
	st.mu.Unlock()
	_ = c.writeRaw(ack.Data)
}

func (c *Conn) readLoop(firstErr chan<- error) {
	buf := make([]byte, MaxPacketSize+64)
	for {
		n, _, err := c.pc.ReadFrom(buf)
		if err != nil {
			if isTransientUDPReadError(err) {
				c.conf.ErrorLog.Debug("transient UDP read error", "error", err, "addr", c.raddr.String())
				continue
			}
			if firstErr != nil {
				select {
				case firstErr <- err:
				default:
				}
			}
			c.signalErr(err)
			return
		}
		c.handleDatagram(append([]byte(nil), buf[:n]...))
		firstErr = nil
	}
}

func (c *Conn) writeRaw(data []byte) error {
	timer, stop := c.writeDeadlineTimer()
	if stop != nil {
		defer stop()
	}
	if c.own == nil && c.conf.ExtraPacketLayer != nil {
		var ok bool
		data, ok = c.conf.ExtraPacketLayer.ProcessOutboundPacket(c.raddr, data)
		if !ok {
			return ErrInvalidPacket
		}
	}
	done := make(chan error, 1)
	go func() {
		var err error
		if c.own != nil {
			err = c.own.writePacket(data, c.raddr)
		} else {
			_, err = c.pc.WriteTo(data, c.raddr)
		}
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-timer:
		return osErrDeadlineExceeded{}
	case <-c.ctx.Done():
		return context.Cause(c.ctx)
	}
}

// Close closes the connection and sends a LiteNetLib disconnect packet.
func (c *Conn) Close() error {
	return c.CloseWithData(nil)
}

// CloseWithData closes the connection and includes data in the disconnect packet.
func (c *Conn) CloseWithData(data []byte) error {
	if len(data) > MaxPacketSize-protocol.HeaderSizeFor(protocol.PropertyDisconnect) {
		return c.error(ErrTooBigPacket, "close")
	}
	p := protocol.MakeDisconnect(c.connectTime, c.connectionNumber, data)
	_ = c.writeRaw(p.Data)
	c.setDisconnectInfo(DisconnectInfo{
		Reason: DisconnectReasonDisconnectPeerCalled,
		Data:   append([]byte(nil), data...),
		Err:    ErrConnClosed,
	})
	c.closeLocal(ErrConnClosed)
	return nil
}

// DisconnectInfo returns a copy of the last known disconnect details.
func (c *Conn) DisconnectInfo() DisconnectInfo {
	c.disconnectMu.Lock()
	defer c.disconnectMu.Unlock()
	info := c.disconnectInfo
	info.Data = append([]byte(nil), info.Data...)
	return info
}

// DisconnectData returns a copy of the custom data carried by the last
// LiteNetLib disconnect packet.
func (c *Conn) DisconnectData() []byte {
	c.disconnectMu.Lock()
	defer c.disconnectMu.Unlock()
	return append([]byte(nil), c.disconnectInfo.Data...)
}

func (c *Conn) closeLocal(cause any) {
	c.once.Do(func() {
		if err, ok := cause.(error); ok {
			c.ensureDisconnectInfo(DisconnectInfo{Reason: DisconnectReasonRemoteConnectionClose, Err: err})
		}
		if err, ok := cause.(error); ok {
			c.cancel(err)
		} else {
			c.cancel(ErrConnClosed)
		}
		if c.own == nil && c.pc != nil {
			_ = c.pc.Close()
		}
	})
}

func (c *Conn) setDisconnectInfo(info DisconnectInfo) {
	c.disconnectMu.Lock()
	c.disconnectInfo = info
	c.disconnectInfo.Data = append([]byte(nil), info.Data...)
	c.disconnectMu.Unlock()
}

func (c *Conn) ensureDisconnectInfo(info DisconnectInfo) {
	c.disconnectMu.Lock()
	if c.disconnectInfo.Err == nil && c.disconnectInfo.Data == nil && c.disconnectInfo.Reason == 0 {
		c.disconnectInfo = info
		c.disconnectInfo.Data = append([]byte(nil), info.Data...)
	}
	c.disconnectMu.Unlock()
}

func (c *Conn) signalErr(err error) {
	select {
	case c.errCh <- err:
	default:
	}
}

// LocalAddr returns the local network address.
func (c *Conn) LocalAddr() net.Addr {
	if c.pc == nil {
		return nil
	}
	return c.pc.LocalAddr()
}

// RemoteAddr returns the remote peer address.
func (c *Conn) RemoteAddr() net.Addr {
	return c.raddr
}

// SetDeadline sets both read and write deadlines.
func (c *Conn) SetDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	c.readDeadline = t
	c.writeDeadline = t
	c.deadlineMu.Unlock()
	return nil
}

// SetReadDeadline sets the deadline for future Read and ReadPacket calls.
func (c *Conn) SetReadDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	c.readDeadline = t
	c.deadlineMu.Unlock()
	return nil
}

// SetWriteDeadline sets the deadline for future Write calls.
func (c *Conn) SetWriteDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	c.writeDeadline = t
	c.deadlineMu.Unlock()
	return nil
}

// Context is canceled when the connection closes.
func (c *Conn) Context() context.Context {
	return c.ctx
}

// State returns the current LiteNetLib connection state.
func (c *Conn) State() ConnectionState {
	return ConnectionState(c.state.Load())
}

func (c *Conn) error(err error, op string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		err = ErrConnClosed
	}
	var source net.Addr
	var addr net.Addr
	if c.pc != nil {
		source = c.LocalAddr()
	}
	addr = c.RemoteAddr()
	return &net.OpError{Op: op, Net: "litenetlib", Source: source, Addr: addr, Err: err}
}

func (c *Conn) readDeadlineTimer() (<-chan time.Time, func()) {
	c.deadlineMu.Lock()
	deadline := c.readDeadline
	c.deadlineMu.Unlock()
	return deadlineTimer(deadline)
}

func (c *Conn) writeDeadlineTimer() (<-chan time.Time, func()) {
	c.deadlineMu.Lock()
	deadline := c.writeDeadline
	c.deadlineMu.Unlock()
	return deadlineTimer(deadline)
}

func deadlineTimer(deadline time.Time) (<-chan time.Time, func()) {
	if deadline.IsZero() {
		return nil, nil
	}
	d := time.Until(deadline)
	if d <= 0 {
		ch := make(chan time.Time)
		close(ch)
		return ch, nil
	}
	timer := time.NewTimer(d)
	return timer.C, func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}
}

type osErrDeadlineExceeded struct{}

func (osErrDeadlineExceeded) Error() string   { return "i/o timeout" }
func (osErrDeadlineExceeded) Timeout() bool   { return true }
func (osErrDeadlineExceeded) Temporary() bool { return true }

var _ net.Conn = (*Conn)(nil)
