package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"os"
	"strings"
	"time"

	litenetlib "github.com/RedLaderDev/go-litenetlib"
)

type scenario struct {
	name    string
	method  litenetlib.DeliveryMethod
	channel byte
	text    string
	reply   string
}

var scenarios = []scenario{
	{name: "reliable-ordered", method: litenetlib.ReliableOrdered, channel: 0, text: "go:reliable-ordered", reply: "csharp:reliable-ordered"},
	{name: "reliable-unordered", method: litenetlib.ReliableUnordered, channel: 1, text: "go:reliable-unordered", reply: "csharp:reliable-unordered"},
	{name: "sequenced", method: litenetlib.Sequenced, channel: 2, text: "go:sequenced", reply: "csharp:sequenced"},
	{name: "reliable-sequenced", method: litenetlib.ReliableSequenced, channel: 3, text: "go:reliable-sequenced", reply: "csharp:reliable-sequenced"},
	{name: "unreliable", method: litenetlib.Unreliable, channel: 0, text: "go:unreliable", reply: "csharp:unreliable"},
	{name: "fragmented", method: litenetlib.ReliableOrdered, channel: 0, text: "go:" + stringOf('y', litenetlib.MaxPacketSize*2), reply: "csharp:fragmented"},
}

const (
	burstCount         = litenetlib.DefaultWindowSize + 16
	interopReadTimeout = 20 * time.Second
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9051", "server address")
	key := flag.String("key", "test_server", "connection key")
	layerName := flag.String("layer", "none", "packet layer: none, crc32c, xor")
	expectError := flag.String("expect-error", "", "expected dial error: rejected, peer-not-found")
	mode := flag.String("mode", "normal", "interop mode: normal, reconnect, reconnect-unordered, reconnect-reliable-sequenced")
	flag.Parse()

	if strings.HasPrefix(*mode, "reconnect") {
		runReconnect(*addr, *key, *layerName, *mode)
		return
	}

	conn, err := litenetlib.Dialer{
		Key:              encodeKey(*key),
		ChannelsCount:    4,
		ExtraPacketLayer: packetLayer(*layerName),
		ErrorLog:         slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})),
		Timeout:          3 * time.Second,
	}.DialContext(contextWithTimeout(3*time.Second), *addr)
	if *expectError != "" {
		if !matchesExpectedError(err, *expectError) {
			log.Fatalf("dial error mismatch: got %v want %s", err, *expectError)
		}
		fmt.Printf("DIAL_ERROR %s\n", *expectError)
		return
	}
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	time.Sleep(200 * time.Millisecond)

	for _, s := range scenarios {
		if _, err := conn.WriteDelivery(encodeText(s.text), s.method, s.channel); err != nil {
			log.Fatal(err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(interopReadTimeout))
		packet, err := conn.ReadPacketEvent()
		if err != nil {
			log.Fatal(err)
		}
		text := decodeText(packet.Data)
		if packet.DeliveryMethod != s.method || packet.Channel != s.channel || text != s.reply {
			log.Fatalf("scenario %s mismatch: method=%d channel=%d data=%q", s.name, packet.DeliveryMethod, packet.Channel, text)
		}
		fmt.Printf("RECV scenario=%s method=%d channel=%d len=%d\n", s.name, packet.DeliveryMethod, packet.Channel, len(text))
	}
	for i := range burstCount {
		if _, err := conn.WriteDelivery(encodeText(fmt.Sprintf("go:burst:%02d", i)), litenetlib.ReliableOrdered, 0); err != nil {
			log.Fatal(err)
		}
	}
	fmt.Printf("BURST sent=%d\n", burstCount)
	for i := range burstCount {
		_ = conn.SetReadDeadline(time.Now().Add(interopReadTimeout))
		packet, err := conn.ReadPacketEvent()
		if err != nil {
			log.Fatal(err)
		}
		text := decodeText(packet.Data)
		want := fmt.Sprintf("csharp:burst:%02d", i)
		if packet.DeliveryMethod != litenetlib.ReliableOrdered || packet.Channel != 0 || text != want {
			log.Fatalf("burst mismatch index=%d method=%d channel=%d data=%q", i, packet.DeliveryMethod, packet.Channel, text)
		}
	}
	fmt.Printf("BURST recv=%d\n", burstCount)
	for i := range burstCount {
		if _, err := conn.WriteDelivery(encodeText(fmt.Sprintf("go:unordered-burst:%02d", i)), litenetlib.ReliableUnordered, 1); err != nil {
			log.Fatal(err)
		}
	}
	fmt.Printf("UNORDERED_BURST sent=%d\n", burstCount)
	seenUnordered := make([]bool, burstCount)
	for i := range burstCount {
		_ = conn.SetReadDeadline(time.Now().Add(interopReadTimeout))
		packet, err := conn.ReadPacketEvent()
		if err != nil {
			log.Fatal(err)
		}
		text := decodeText(packet.Data)
		idx := parseIndexedText("csharp:unordered-burst:", text)
		if packet.DeliveryMethod != litenetlib.ReliableUnordered || packet.Channel != 1 || idx < 0 || idx >= burstCount {
			log.Fatalf("unordered burst mismatch read=%d method=%d channel=%d data=%q", i, packet.DeliveryMethod, packet.Channel, text)
		}
		if seenUnordered[idx] {
			log.Fatalf("duplicate unordered burst reply index=%d", idx)
		}
		seenUnordered[idx] = true
	}
	for i, ok := range seenUnordered {
		if !ok {
			log.Fatalf("missing unordered burst reply index=%d", i)
		}
	}
	fmt.Printf("UNORDERED_BURST recv=%d\n", burstCount)
	for i := range burstCount {
		if _, err := conn.WriteDelivery(encodeText(fmt.Sprintf("go:reliable-sequenced-burst:%02d", i)), litenetlib.ReliableSequenced, 3); err != nil {
			log.Fatal(err)
		}
	}
	fmt.Printf("RELIABLE_SEQUENCED_BURST sent=%d\n", burstCount)
	_ = conn.SetReadDeadline(time.Now().Add(interopReadTimeout))
	packet, err := conn.ReadPacketEvent()
	if err != nil {
		log.Fatal(err)
	}
	text := decodeText(packet.Data)
	wantSequenced := fmt.Sprintf("csharp:reliable-sequenced-burst:%02d", burstCount-1)
	if packet.DeliveryMethod != litenetlib.ReliableSequenced || packet.Channel != 3 || text != wantSequenced {
		log.Fatalf("reliable sequenced burst mismatch method=%d channel=%d data=%q", packet.DeliveryMethod, packet.Channel, text)
	}
	fmt.Printf("RELIABLE_SEQUENCED_BURST recv=1\n")
	if _, err := conn.WriteMerged([][]byte{encodeText("go:merged:one"), encodeText("go:merged:two")}, litenetlib.ReliableOrdered, 0); err != nil {
		log.Fatal(err)
	}
	for _, want := range []string{"csharp:merged:one", "csharp:merged:two"} {
		_ = conn.SetReadDeadline(time.Now().Add(interopReadTimeout))
		packet, err := conn.ReadPacketEvent()
		if err != nil {
			log.Fatal(err)
		}
		text := decodeText(packet.Data)
		if packet.DeliveryMethod != litenetlib.ReliableOrdered || packet.Channel != 0 || text != want {
			log.Fatalf("merged mismatch: method=%d channel=%d data=%q", packet.DeliveryMethod, packet.Channel, text)
		}
		fmt.Printf("RECV scenario=merged method=%d channel=%d len=%d\n", packet.DeliveryMethod, packet.Channel, len(text))
	}
	_ = conn.SetReadDeadline(time.Now().Add(interopReadTimeout))
	packet, err = conn.ReadPacketEvent()
	if err != nil {
		log.Fatal(err)
	}
	text = decodeText(packet.Data)
	if packet.DeliveryMethod != litenetlib.ReliableOrdered || packet.Channel != 0 || text != "csharp:delivery-event" {
		log.Fatalf("delivery-event receive mismatch: method=%d channel=%d data=%q", packet.DeliveryMethod, packet.Channel, text)
	}
	fmt.Printf("RECV scenario=delivery-event method=%d channel=%d len=%d\n", packet.DeliveryMethod, packet.Channel, len(text))
	if _, err := conn.WriteDeliveryEvent(encodeText("go:delivery-event"), litenetlib.ReliableOrdered, 0, "go-delivery-id"); err != nil {
		log.Fatal(err)
	}
	select {
	case evt := <-conn.DeliveryEvents():
		if evt.UserData != "go-delivery-id" {
			log.Fatalf("delivery event mismatch: %v", evt.UserData)
		}
		fmt.Printf("DELIVERED userData=%v\n", evt.UserData)
	case <-time.After(interopReadTimeout):
		log.Fatal("delivery event timed out")
	}
	_ = conn.SetReadDeadline(time.Now().Add(interopReadTimeout))
	if _, err := conn.ReadPacketEvent(); err == nil {
		log.Fatal("expected disconnect")
	}
	info := conn.DisconnectInfo()
	if decodeText(info.Data) != "csharp:disconnect" {
		log.Fatalf("disconnect data mismatch: reason=%d data=%q", info.Reason, decodeText(info.Data))
	}
	fmt.Printf("DISCONNECT reason=%d len=%d\n", info.Reason, len(decodeText(info.Data)))
	fmt.Println("DONE")
}

func runReconnect(addr, key, layerName, mode string) {
	method, channel := reconnectDelivery(mode)
	for i := 0; i < 2; i++ {
		conn, err := litenetlib.Dialer{
			Key:              encodeKey(key),
			ChannelsCount:    4,
			ExtraPacketLayer: packetLayer(layerName),
			ErrorLog:         slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})),
			Timeout:          3 * time.Second,
		}.DialContext(contextWithTimeout(3*time.Second), addr)
		if err != nil {
			log.Fatal(err)
		}
		time.Sleep(200 * time.Millisecond)

		text := fmt.Sprintf("go:reconnect:%d", i)
		if _, err := conn.WriteDelivery(encodeText(text), method, channel); err != nil {
			log.Fatal(err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(interopReadTimeout))
		packet, err := conn.ReadPacketEvent()
		if err != nil {
			log.Fatal(err)
		}
		want := fmt.Sprintf("csharp:reconnect:%d", i)
		got := decodeText(packet.Data)
		if packet.DeliveryMethod != method || packet.Channel != channel || got != want {
			log.Fatalf("reconnect session %d mismatch: method=%d channel=%d data=%q", i, packet.DeliveryMethod, packet.Channel, got)
		}
		if err := conn.CloseWithData(encodeText(fmt.Sprintf("go:reconnect-close:%d", i))); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("RECONNECT session=%d\n", i)
		time.Sleep(200 * time.Millisecond)
	}
	fmt.Println("DONE")
}

func reconnectDelivery(mode string) (litenetlib.DeliveryMethod, byte) {
	switch mode {
	case "reconnect-unordered":
		return litenetlib.ReliableUnordered, 1
	case "reconnect-reliable-sequenced":
		return litenetlib.ReliableSequenced, 3
	default:
		return litenetlib.ReliableOrdered, 0
	}
}

func matchesExpectedError(err error, name string) bool {
	switch name {
	case "rejected":
		return errors.Is(err, litenetlib.ErrConnectionRejected)
	case "peer-not-found":
		return errors.Is(err, litenetlib.ErrPeerNotFound)
	default:
		return false
	}
}

func encodeText(text string) []byte {
	w := litenetlib.NewDataWriterSize(len(text) + 2)
	w.PutString(text)
	return w.CopyBytes()
}

func decodeText(data []byte) string {
	r := litenetlib.NewDataReader(data)
	text, err := r.String()
	if err == nil {
		return text
	}
	return string(data)
}

func stringOf(ch byte, n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = ch
	}
	return string(b)
}

func parseIndexedText(prefix, text string) int {
	if len(text) != len(prefix)+2 || text[:len(prefix)] != prefix {
		return -1
	}
	var idx int
	if _, err := fmt.Sscanf(text[len(prefix):], "%02d", &idx); err != nil {
		return -1
	}
	return idx
}

func encodeKey(key string) []byte {
	w := litenetlib.NewDataWriterSize(len(key) + 2)
	w.PutString(key)
	return w.CopyBytes()
}

func contextWithTimeout(timeout time.Duration) context.Context {
	ctx, _ := context.WithTimeout(context.Background(), timeout)
	return ctx
}

func packetLayer(name string) litenetlib.PacketLayer {
	switch name {
	case "none", "":
		return nil
	case "crc32c":
		return litenetlib.NewCRC32CLayer()
	case "xor":
		return litenetlib.NewXORLayerString("interop-key")
	default:
		log.Fatalf("unknown packet layer %q", name)
		return nil
	}
}
