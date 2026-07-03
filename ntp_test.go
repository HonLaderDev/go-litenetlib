package litenetlib

import (
	"errors"
	"testing"
	"time"
)

func TestNewNTPRequestMatchesLiteNetLibDefaults(t *testing.T) {
	now := time.Date(2024, 1, 2, 3, 4, 5, 600_000_000, time.UTC)
	packet := NewNTPRequest(now)
	data := packet.Bytes()

	if len(data) != ntpPacketSize {
		t.Fatalf("len = %d want %d", len(data), ntpPacketSize)
	}
	if data[0] != 0x23 {
		t.Fatalf("first byte = %#x want 0x23", data[0])
	}
	if packet.Mode() != NTPModeClient {
		t.Fatalf("mode = %d want %d", packet.Mode(), NTPModeClient)
	}
	if packet.VersionNumber() != 4 {
		t.Fatalf("version = %d want 4", packet.VersionNumber())
	}
	transmit, ok := packet.TransmitTimestamp()
	if !ok {
		t.Fatal("missing transmit timestamp")
	}
	if diff := absDuration(transmit.Sub(now)); diff > time.Microsecond {
		t.Fatalf("transmit timestamp = %v want %v diff %v", transmit, now, diff)
	}

	data[0] = 0
	if packet.Mode() != NTPModeClient {
		t.Fatal("Bytes returned mutable packet storage")
	}
}

func TestNTPReplyRoundTripAndCorrectionOffset(t *testing.T) {
	origin := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	receive := origin.Add(50 * time.Millisecond)
	transmit := receive.Add(20 * time.Millisecond)
	destination := transmit.Add(70 * time.Millisecond)

	reply := NTPPacket{bytes: make([]byte, ntpPacketSize)}
	reply.SetMode(NTPModeServer)
	reply.SetVersionNumber(4)
	reply.bytes[1] = 1
	reply.SetOriginTimestamp(origin)
	reply.SetReceiveTimestamp(receive)
	reply.SetTransmitTimestamp(transmit)

	packet, err := ParseNTPPacket(reply.Bytes(), destination)
	if err != nil {
		t.Fatal(err)
	}
	if err := packet.ValidateReply(); err != nil {
		t.Fatal(err)
	}
	rtt, err := packet.RoundTripTime()
	if err != nil {
		t.Fatal(err)
	}
	if rtt != 120*time.Millisecond {
		t.Fatalf("round trip = %v want 120ms", rtt)
	}
	offset, err := packet.CorrectionOffset()
	if err != nil {
		t.Fatal(err)
	}
	if offset != -10*time.Millisecond {
		t.Fatalf("correction offset = %v want -10ms", offset)
	}
}

func TestNewNTPReplyBuildsLiteNetLibCompatibleServerPacket(t *testing.T) {
	origin := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	receive := origin.Add(25 * time.Millisecond)
	transmit := receive.Add(10 * time.Millisecond)
	destination := transmit.Add(40 * time.Millisecond)

	request := NewNTPRequest(origin)
	reply, err := NewNTPReply(request, receive, transmit)
	if err != nil {
		t.Fatal(err)
	}
	if reply.Mode() != NTPModeServer {
		t.Fatalf("mode = %d want server", reply.Mode())
	}
	if reply.VersionNumber() != request.VersionNumber() {
		t.Fatalf("version = %d want %d", reply.VersionNumber(), request.VersionNumber())
	}
	if reply.Stratum() != 1 {
		t.Fatalf("stratum = %d want 1", reply.Stratum())
	}
	if reply.ReferenceID() != 0x4c4f434c {
		t.Fatalf("reference id = %#x want LOCL", reply.ReferenceID())
	}
	parsed, err := ParseNTPPacket(reply.Bytes(), destination)
	if err != nil {
		t.Fatal(err)
	}
	if err := parsed.ValidateReply(); err != nil {
		t.Fatal(err)
	}
	replyOrigin, ok := parsed.OriginTimestamp()
	if !ok || absDuration(replyOrigin.Sub(origin)) > time.Microsecond {
		t.Fatalf("origin = %v ok=%v want %v", replyOrigin, ok, origin)
	}
	rtt, err := parsed.RoundTripTime()
	if err != nil {
		t.Fatal(err)
	}
	if rtt != 65*time.Millisecond {
		t.Fatalf("round trip = %v want 65ms", rtt)
	}
	offset, err := parsed.CorrectionOffset()
	if err != nil {
		t.Fatal(err)
	}
	if offset != -7*time.Millisecond-500*time.Microsecond {
		t.Fatalf("correction offset = %v want -7.5ms", offset)
	}
}

func TestParseNTPPacketRejectsShortPacket(t *testing.T) {
	_, err := ParseNTPPacket(make([]byte, ntpPacketSize-1), time.Now())
	if !errors.Is(err, ErrNTPPacketTooShort) {
		t.Fatalf("err = %v want %v", err, ErrNTPPacketTooShort)
	}
}

func TestNTPValidationErrors(t *testing.T) {
	request := NewNTPRequest(time.Now())
	request.SetVersionNumber(0)
	if err := request.ValidateRequest(); !errors.Is(err, ErrNTPInvalidVersion) {
		t.Fatalf("request err = %v want %v", err, ErrNTPInvalidVersion)
	}

	reply := NTPPacket{bytes: make([]byte, ntpPacketSize)}
	reply.SetMode(NTPModeServer)
	reply.SetVersionNumber(4)
	reply.bytes[1] = 0
	if err := reply.ValidateReply(); !errors.Is(err, ErrNTPKissOfDeath) {
		t.Fatalf("reply err = %v want %v", err, ErrNTPKissOfDeath)
	}

	reply.bytes[1] = 1
	reply.bytes[0] |= 0xc0
	if err := reply.ValidateReply(); !errors.Is(err, ErrNTPUnsynchronizedClock) {
		t.Fatalf("reply err = %v want %v", err, ErrNTPUnsynchronizedClock)
	}
}

func absDuration(v time.Duration) time.Duration {
	if v < 0 {
		return -v
	}
	return v
}
