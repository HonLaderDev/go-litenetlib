package litenetlib

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	"time"
)

const ntpPacketSize = 48

var ntpEpoch = time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC)

var (
	ErrNTPPacketTooShort      = errors.New("SNTP packet must be at least 48 bytes long")
	ErrNTPInvalidMode         = errors.New("invalid SNTP packet mode")
	ErrNTPInvalidVersion      = errors.New("SNTP protocol version is not specified")
	ErrNTPKissOfDeath         = errors.New("received Kiss-o'-Death SNTP packet")
	ErrNTPUnsynchronizedClock = errors.New("SNTP server has unsynchronized clock")
	ErrNTPMissingTimestamp    = errors.New("SNTP timestamp is missing")
)

// NTPLeapIndicator is the two-bit leap indicator field in an SNTP packet.
type NTPLeapIndicator uint8

const (
	NTPLeapNoWarning NTPLeapIndicator = iota
	NTPLeapLastMinuteHas61Seconds
	NTPLeapLastMinuteHas59Seconds
	NTPLeapAlarmCondition
)

// NTPMode is the SNTP packet mode field.
type NTPMode uint8

const (
	NTPModeClient NTPMode = 3
	NTPModeServer NTPMode = 4
)

// NTPPacket stores a 48-byte SNTP packet plus local destination timestamp data.
type NTPPacket struct {
	bytes                   []byte
	destinationTimestamp    time.Time
	hasDestinationTimestamp bool
}

// NTPResponse is the result of a successful RequestNTP call.
type NTPResponse struct {
	Time             time.Time
	RoundTrip        time.Duration
	CorrectionOffset time.Duration
	RemoteAddr       net.Addr
	Packet           NTPPacket
}

// NewNTPRequest builds a LiteNetLib-compatible SNTP client request.
func NewNTPRequest(now time.Time) NTPPacket {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	p := NTPPacket{bytes: make([]byte, ntpPacketSize)}
	p.SetMode(NTPModeClient)
	p.SetVersionNumber(4)
	p.SetTransmitTimestamp(now.UTC())
	return p
}

// NewNTPReply builds a server reply for request.
func NewNTPReply(request NTPPacket, receiveTimestamp, transmitTimestamp time.Time) (NTPPacket, error) {
	if err := request.ValidateRequest(); err != nil {
		return NTPPacket{}, err
	}
	origin, ok := request.TransmitTimestamp()
	if !ok {
		return NTPPacket{}, fmt.Errorf("%w: request transmit timestamp", ErrNTPMissingTimestamp)
	}
	if receiveTimestamp.IsZero() {
		receiveTimestamp = time.Now().UTC()
	}
	if transmitTimestamp.IsZero() {
		transmitTimestamp = receiveTimestamp
	}
	p := NTPPacket{bytes: make([]byte, ntpPacketSize)}
	p.SetMode(NTPModeServer)
	version := request.VersionNumber()
	if version == 0 {
		version = 4
	}
	p.SetVersionNumber(version)
	p.SetStratum(1)
	p.SetPoll(request.Poll())
	p.SetPrecision(-20)
	p.SetRootDelay(0)
	p.SetRootDispersion(0)
	p.SetReferenceID(0x4c4f434c)
	p.SetReferenceTimestamp(receiveTimestamp.UTC())
	p.SetOriginTimestamp(origin)
	p.SetReceiveTimestamp(receiveTimestamp.UTC())
	p.SetTransmitTimestamp(transmitTimestamp.UTC())
	return p, nil
}

// ParseNTPPacket parses an SNTP packet and records destinationTimestamp if set.
func ParseNTPPacket(data []byte, destinationTimestamp time.Time) (NTPPacket, error) {
	if len(data) < ntpPacketSize {
		return NTPPacket{}, ErrNTPPacketTooShort
	}
	p := NTPPacket{bytes: append([]byte(nil), data...)}
	if !destinationTimestamp.IsZero() {
		p.SetDestinationTimestamp(destinationTimestamp.UTC())
	}
	return p, nil
}

// Bytes returns a copy of the raw SNTP packet bytes.
func (p NTPPacket) Bytes() []byte {
	return append([]byte(nil), p.bytes...)
}

// LeapIndicator returns the packet leap indicator.
func (p NTPPacket) LeapIndicator() NTPLeapIndicator {
	return NTPLeapIndicator((p.bytes[0] & 0xc0) >> 6)
}

// SetLeapIndicator sets the packet leap indicator.
func (p NTPPacket) SetLeapIndicator(value NTPLeapIndicator) {
	p.bytes[0] = (p.bytes[0] &^ 0xc0) | byte(value<<6)
}

// VersionNumber returns the SNTP version field.
func (p NTPPacket) VersionNumber() int {
	return int((p.bytes[0] & 0x38) >> 3)
}

// SetVersionNumber sets the SNTP version field.
func (p NTPPacket) SetVersionNumber(version int) {
	p.bytes[0] = (p.bytes[0] &^ 0x38) | byte(version<<3)
}

// Mode returns the SNTP mode field.
func (p NTPPacket) Mode() NTPMode {
	return NTPMode(p.bytes[0] & 0x07)
}

// SetMode sets the SNTP mode field.
func (p NTPPacket) SetMode(mode NTPMode) {
	p.bytes[0] = (p.bytes[0] &^ 0x07) | byte(mode)
}

// Stratum returns the stratum field.
func (p NTPPacket) Stratum() int {
	return int(p.bytes[1])
}

// SetStratum sets the stratum field.
func (p NTPPacket) SetStratum(value int) {
	p.bytes[1] = byte(value)
}

// Poll returns the poll interval exponent.
func (p NTPPacket) Poll() int {
	return int(p.bytes[2])
}

// SetPoll sets the poll interval exponent.
func (p NTPPacket) SetPoll(value int) {
	p.bytes[2] = byte(value)
}

// Precision returns the clock precision exponent.
func (p NTPPacket) Precision() int {
	return int(int8(p.bytes[3]))
}

// SetPrecision sets the clock precision exponent.
func (p NTPPacket) SetPrecision(value int) {
	p.bytes[3] = byte(int8(value))
}

// RootDelay returns the root delay field.
func (p NTPPacket) RootDelay() time.Duration {
	return ntpDuration32(p.bytes[4:8])
}

// SetRootDelay sets the root delay field.
func (p NTPPacket) SetRootDelay(value time.Duration) {
	setNTPDuration32(p.bytes[4:8], value)
}

// RootDispersion returns the root dispersion field.
func (p NTPPacket) RootDispersion() time.Duration {
	return ntpDuration32(p.bytes[8:12])
}

// SetRootDispersion sets the root dispersion field.
func (p NTPPacket) SetRootDispersion(value time.Duration) {
	setNTPDuration32(p.bytes[8:12], value)
}

// ReferenceID returns the reference identifier field.
func (p NTPPacket) ReferenceID() uint32 {
	return binary.BigEndian.Uint32(p.bytes[12:16])
}

// SetReferenceID sets the reference identifier field.
func (p NTPPacket) SetReferenceID(value uint32) {
	binary.BigEndian.PutUint32(p.bytes[12:16], value)
}

// ReferenceTimestamp returns the reference timestamp if present.
func (p NTPPacket) ReferenceTimestamp() (time.Time, bool) {
	return ntpTime64(p.bytes[16:24])
}

// SetReferenceTimestamp sets the reference timestamp.
func (p NTPPacket) SetReferenceTimestamp(t time.Time) {
	setNTPTime64(p.bytes[16:24], t)
}

// OriginTimestamp returns the origin timestamp if present.
func (p NTPPacket) OriginTimestamp() (time.Time, bool) {
	return ntpTime64(p.bytes[24:32])
}

// SetOriginTimestamp sets the origin timestamp.
func (p NTPPacket) SetOriginTimestamp(t time.Time) {
	setNTPTime64(p.bytes[24:32], t)
}

// ReceiveTimestamp returns the receive timestamp if present.
func (p NTPPacket) ReceiveTimestamp() (time.Time, bool) {
	return ntpTime64(p.bytes[32:40])
}

// SetReceiveTimestamp sets the receive timestamp.
func (p NTPPacket) SetReceiveTimestamp(t time.Time) {
	setNTPTime64(p.bytes[32:40], t)
}

// TransmitTimestamp returns the transmit timestamp if present.
func (p NTPPacket) TransmitTimestamp() (time.Time, bool) {
	return ntpTime64(p.bytes[40:48])
}

// SetTransmitTimestamp sets the transmit timestamp.
func (p NTPPacket) SetTransmitTimestamp(t time.Time) {
	setNTPTime64(p.bytes[40:48], t)
}

// DestinationTimestamp returns the local destination timestamp if present.
func (p NTPPacket) DestinationTimestamp() (time.Time, bool) {
	return p.destinationTimestamp, p.hasDestinationTimestamp
}

// SetDestinationTimestamp records the local receive time for response math.
func (p *NTPPacket) SetDestinationTimestamp(t time.Time) {
	p.destinationTimestamp = t
	p.hasDestinationTimestamp = !t.IsZero()
}

// RoundTripTime returns the SNTP round-trip delay.
func (p NTPPacket) RoundTripTime() (time.Duration, error) {
	origin, receive, transmit, destination, err := p.timestamps()
	if err != nil {
		return 0, err
	}
	return receive.Sub(origin) + destination.Sub(transmit), nil
}

// CorrectionOffset returns the local clock correction offset.
func (p NTPPacket) CorrectionOffset() (time.Duration, error) {
	origin, receive, transmit, destination, err := p.timestamps()
	if err != nil {
		return 0, err
	}
	return (receive.Sub(origin) - destination.Sub(transmit)) / 2, nil
}

// ValidateRequest validates p as a client SNTP request.
func (p NTPPacket) ValidateRequest() error {
	if p.Mode() != NTPModeClient {
		return fmt.Errorf("%w: this is not a request SNTP packet", ErrNTPInvalidMode)
	}
	if p.VersionNumber() == 0 {
		return ErrNTPInvalidVersion
	}
	if _, ok := p.TransmitTimestamp(); !ok {
		return fmt.Errorf("%w: transmit timestamp", ErrNTPMissingTimestamp)
	}
	return nil
}

// ValidateReply validates p as a server SNTP reply.
func (p NTPPacket) ValidateReply() error {
	if p.Mode() != NTPModeServer {
		return fmt.Errorf("%w: this is not a reply SNTP packet", ErrNTPInvalidMode)
	}
	if p.VersionNumber() == 0 {
		return ErrNTPInvalidVersion
	}
	if p.Stratum() == 0 {
		return fmt.Errorf("%w with code 0x%x", ErrNTPKissOfDeath, p.ReferenceID())
	}
	if p.LeapIndicator() == NTPLeapAlarmCondition {
		return ErrNTPUnsynchronizedClock
	}
	_, _, _, _, err := p.timestamps()
	return err
}

func (p NTPPacket) timestamps() (time.Time, time.Time, time.Time, time.Time, error) {
	origin, ok := p.OriginTimestamp()
	if !ok {
		return time.Time{}, time.Time{}, time.Time{}, time.Time{}, fmt.Errorf("%w: origin timestamp", ErrNTPMissingTimestamp)
	}
	receive, ok := p.ReceiveTimestamp()
	if !ok {
		return time.Time{}, time.Time{}, time.Time{}, time.Time{}, fmt.Errorf("%w: receive timestamp", ErrNTPMissingTimestamp)
	}
	transmit, ok := p.TransmitTimestamp()
	if !ok {
		return time.Time{}, time.Time{}, time.Time{}, time.Time{}, fmt.Errorf("%w: transmit timestamp", ErrNTPMissingTimestamp)
	}
	destination, ok := p.DestinationTimestamp()
	if !ok {
		return time.Time{}, time.Time{}, time.Time{}, time.Time{}, fmt.Errorf("%w: destination timestamp", ErrNTPMissingTimestamp)
	}
	return origin, receive, transmit, destination, nil
}

// RequestNTP sends one SNTP request to address and returns timing data.
func RequestNTP(address string, timeout time.Duration) (NTPResponse, error) {
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	conn, err := net.DialTimeout("udp", address, timeout)
	if err != nil {
		return NTPResponse{}, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))

	request := NewNTPRequest(time.Now().UTC())
	if err := request.ValidateRequest(); err != nil {
		return NTPResponse{}, err
	}
	if _, err := conn.Write(request.bytes); err != nil {
		return NTPResponse{}, err
	}

	resp := make([]byte, ntpPacketSize)
	n, err := conn.Read(resp)
	if err != nil {
		return NTPResponse{}, err
	}
	packet, err := ParseNTPPacket(resp[:n], time.Now().UTC())
	if err != nil {
		return NTPResponse{}, err
	}
	if err := packet.ValidateReply(); err != nil {
		return NTPResponse{}, err
	}
	t, _ := packet.TransmitTimestamp()
	roundTrip, _ := packet.RoundTripTime()
	offset, _ := packet.CorrectionOffset()
	return NTPResponse{
		Time:             t,
		RoundTrip:        roundTrip,
		CorrectionOffset: offset,
		RemoteAddr:       conn.RemoteAddr(),
		Packet:           packet,
	}, nil
}

func ntpDuration32(data []byte) time.Duration {
	v := int32(binary.BigEndian.Uint32(data))
	return time.Duration(float64(v) * float64(time.Second) / float64(1<<16))
}

func setNTPDuration32(data []byte, value time.Duration) {
	v := int32(math.Round(float64(value) / float64(time.Second) * float64(1<<16)))
	binary.BigEndian.PutUint32(data, uint32(v))
}

func ntpTime64(data []byte) (time.Time, bool) {
	field := binary.BigEndian.Uint64(data)
	if field == 0 {
		return time.Time{}, false
	}
	ticks := int64(math.Round(float64(field) * (1.0 / (1 << 32) * 10000000.0)))
	return ntpEpoch.Add(time.Duration(ticks * 100)).UTC(), true
}

func setNTPTime64(data []byte, t time.Time) {
	if t.IsZero() {
		binary.BigEndian.PutUint64(data, 0)
		return
	}
	ticks := t.UTC().Sub(ntpEpoch).Nanoseconds() / 100
	field := uint64(math.Round(float64(ticks) * (0.0000001 * (1 << 32))))
	binary.BigEndian.PutUint64(data, field)
}
