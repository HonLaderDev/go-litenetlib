package main

import (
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
	{name: "reliable-ordered", method: litenetlib.ReliableOrdered, channel: 0, text: "csharp:reliable-ordered", reply: "go:reliable-ordered"},
	{name: "reliable-unordered", method: litenetlib.ReliableUnordered, channel: 1, text: "csharp:reliable-unordered", reply: "go:reliable-unordered"},
	{name: "sequenced", method: litenetlib.Sequenced, channel: 2, text: "csharp:sequenced", reply: "go:sequenced"},
	{name: "reliable-sequenced", method: litenetlib.ReliableSequenced, channel: 3, text: "csharp:reliable-sequenced", reply: "go:reliable-sequenced"},
	{name: "unreliable", method: litenetlib.Unreliable, channel: 0, text: "csharp:unreliable", reply: "go:unreliable"},
	{name: "fragmented", method: litenetlib.ReliableOrdered, channel: 0, text: "csharp:" + stringOf('x', litenetlib.MaxPacketSize*2), reply: "go:fragmented"},
}

const (
	burstCount         = litenetlib.DefaultWindowSize + 16
	interopReadTimeout = 20 * time.Second
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9050", "listen address")
	key := flag.String("key", "test_server", "connection key")
	layerName := flag.String("layer", "none", "packet layer: none, crc32c, xor")
	mode := flag.String("mode", "normal", "interop mode: normal, reconnect, reconnect-unordered, reconnect-reliable-sequenced")
	flag.Parse()

	listener, err := litenetlib.ListenConfig{
		Key:              []byte(*key),
		ChannelsCount:    4,
		ExtraPacketLayer: packetLayer(*layerName),
		ErrorLog: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
			Level: slog.LevelInfo,
		})),
	}.Listen(*addr)
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()
	fmt.Println("READY", listener.Addr().String())

	if strings.HasPrefix(*mode, "reconnect") {
		runReconnect(listener, *mode)
		return
	}

	listener.PongData(encodeText("go:pong"))

	rawConn, err := listener.Accept()
	if err != nil {
		log.Fatal(err)
	}
	conn := rawConn.(*litenetlib.Conn)
	defer conn.Close()
	for _, s := range scenarios {
		_ = conn.SetReadDeadline(time.Now().Add(interopReadTimeout))
		packet, err := conn.ReadPacketEvent()
		if err != nil {
			log.Fatal(err)
		}
		text := decodeText(packet.Data)
		if packet.DeliveryMethod != s.method || packet.Channel != s.channel || text != s.text {
			log.Fatalf("scenario %s mismatch: method=%d channel=%d len=%d", s.name, packet.DeliveryMethod, packet.Channel, len(text))
		}
		fmt.Printf("RECV scenario=%s method=%d channel=%d len=%d\n", s.name, packet.DeliveryMethod, packet.Channel, len(text))
		if _, err := conn.WriteDelivery(encodeText(s.reply), s.method, s.channel); err != nil {
			log.Fatal(err)
		}
	}
	for i := range burstCount {
		_ = conn.SetReadDeadline(time.Now().Add(interopReadTimeout))
		packet, err := conn.ReadPacketEvent()
		if err != nil {
			log.Fatalf("burst receive index=%d: %v", i, err)
		}
		text := decodeText(packet.Data)
		want := fmt.Sprintf("csharp:burst:%02d", i)
		if packet.DeliveryMethod != litenetlib.ReliableOrdered || packet.Channel != 0 || text != want {
			log.Fatalf("burst receive mismatch index=%d method=%d channel=%d data=%q", i, packet.DeliveryMethod, packet.Channel, text)
		}
		if _, err := conn.WriteDelivery(encodeText(fmt.Sprintf("go:burst:%02d", i)), litenetlib.ReliableOrdered, 0); err != nil {
			log.Fatal(err)
		}
	}
	fmt.Printf("BURST recv=%d\n", burstCount)
	fmt.Printf("BURST sent=%d\n", burstCount)
	seenUnordered := make([]bool, burstCount)
	for i := range burstCount {
		_ = conn.SetReadDeadline(time.Now().Add(interopReadTimeout))
		packet, err := conn.ReadPacketEvent()
		if err != nil {
			log.Fatalf("unordered burst receive index=%d: %v", i, err)
		}
		text := decodeText(packet.Data)
		idx := parseIndexedText("csharp:unordered-burst:", text)
		if packet.DeliveryMethod != litenetlib.ReliableUnordered || packet.Channel != 1 || idx < 0 || idx >= burstCount {
			log.Fatalf("unordered burst receive mismatch index=%d method=%d channel=%d data=%q", i, packet.DeliveryMethod, packet.Channel, text)
		}
		if seenUnordered[idx] {
			log.Fatalf("duplicate unordered burst index=%d", idx)
		}
		seenUnordered[idx] = true
		if _, err := conn.WriteDelivery(encodeText(fmt.Sprintf("go:unordered-burst:%02d", idx)), litenetlib.ReliableUnordered, 1); err != nil {
			log.Fatal(err)
		}
	}
	for i, ok := range seenUnordered {
		if !ok {
			log.Fatalf("missing unordered burst index=%d", i)
		}
	}
	fmt.Printf("UNORDERED_BURST recv=%d\n", burstCount)
	fmt.Printf("UNORDERED_BURST sent=%d\n", burstCount)
	gotSequencedLatest := false
	deadline := time.Now().Add(interopReadTimeout)
	for time.Now().Before(deadline) {
		_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		packet, err := conn.ReadPacketEvent()
		if err != nil {
			continue
		}
		text := decodeText(packet.Data)
		idx := parseIndexedText("csharp:reliable-sequenced-burst:", text)
		if packet.DeliveryMethod != litenetlib.ReliableSequenced || packet.Channel != 3 || idx < 0 || idx >= burstCount {
			log.Fatalf("reliable sequenced burst receive mismatch method=%d channel=%d data=%q", packet.DeliveryMethod, packet.Channel, text)
		}
		if idx == burstCount-1 {
			gotSequencedLatest = true
			if _, err := conn.WriteDelivery(encodeText(fmt.Sprintf("go:reliable-sequenced-burst:%02d", idx)), litenetlib.ReliableSequenced, 3); err != nil {
				log.Fatal(err)
			}
			break
		}
	}
	if !gotSequencedLatest {
		log.Fatal("reliable sequenced burst latest packet timed out")
	}
	fmt.Printf("RELIABLE_SEQUENCED_BURST recv=1\n")
	fmt.Printf("RELIABLE_SEQUENCED_BURST sent=1\n")
	if _, err := conn.WriteDeliveryEvent(encodeText("go:delivery-event"), litenetlib.ReliableOrdered, 0, "go-server-delivery-id"); err != nil {
		log.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(interopReadTimeout))
	packet, err := conn.ReadPacketEvent()
	if err != nil {
		log.Fatal(err)
	}
	text := decodeText(packet.Data)
	if packet.DeliveryMethod != litenetlib.ReliableOrdered || packet.Channel != 0 || text != "csharp:delivery-event" {
		log.Fatalf("delivery-event mismatch: method=%d channel=%d data=%q", packet.DeliveryMethod, packet.Channel, text)
	}
	fmt.Printf("RECV scenario=delivery-event method=%d channel=%d len=%d\n", packet.DeliveryMethod, packet.Channel, len(text))
	select {
	case evt := <-conn.DeliveryEvents():
		if evt.UserData != "go-server-delivery-id" {
			log.Fatalf("delivery event mismatch: %v", evt.UserData)
		}
		fmt.Printf("DELIVERED userData=%v\n", evt.UserData)
	case <-time.After(interopReadTimeout):
		log.Fatal("delivery event timed out")
	}
	if err := conn.CloseWithData(encodeText("go:disconnect")); err != nil {
		log.Fatal(err)
	}
	time.Sleep(2 * time.Second)
	fmt.Println("DONE")
}

func runReconnect(listener *litenetlib.Listener, mode string) {
	method, channel := reconnectDelivery(mode)
	for i := 0; i < 2; i++ {
		rawConn, err := listener.Accept()
		if err != nil {
			log.Fatal(err)
		}
		conn := rawConn.(*litenetlib.Conn)

		_ = conn.SetReadDeadline(time.Now().Add(interopReadTimeout))
		packet, err := conn.ReadPacketEvent()
		if err != nil {
			log.Fatal(err)
		}
		want := fmt.Sprintf("csharp:reconnect:%d", i)
		text := decodeText(packet.Data)
		fmt.Printf("RECONNECT_RECV session=%d method=%d channel=%d data=%s\n", i, packet.DeliveryMethod, packet.Channel, text)
		if packet.DeliveryMethod != method || packet.Channel != channel || text != want {
			log.Fatalf("reconnect session %d mismatch: method=%d channel=%d data=%q", i, packet.DeliveryMethod, packet.Channel, text)
		}
		if _, err := conn.WriteDelivery(encodeText(fmt.Sprintf("go:reconnect:%d", i)), method, channel); err != nil {
			log.Fatal(err)
		}

		_ = conn.SetReadDeadline(time.Now().Add(interopReadTimeout))
		if _, err := conn.ReadPacketEvent(); err == nil {
			log.Fatal("expected reconnect disconnect")
		}
		info := conn.DisconnectInfo()
		disconnectText := decodeText(info.Data)
		fmt.Printf("RECONNECT_DISCONNECT session=%d reason=%d data=%s\n", i, info.Reason, disconnectText)
		if disconnectText != fmt.Sprintf("csharp:reconnect-close:%d", i) {
			log.Fatalf("reconnect disconnect mismatch session=%d data=%q", i, disconnectText)
		}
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
