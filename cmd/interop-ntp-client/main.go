package main

import (
	"flag"
	"fmt"
	"log"
	"time"

	litenetlib "github.com/RedLaderDev/go-litenetlib"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9123", "NTP UDP server address")
	timeout := flag.Duration("timeout", 5*time.Second, "request timeout")
	flag.Parse()

	resp, err := litenetlib.RequestNTP(*addr, *timeout)
	if err != nil {
		log.Fatal(err)
	}
	packet := resp.Packet
	fmt.Printf(
		"NTP mode=%d version=%d stratum=%d rtt_ms=%.3f offset_ms=%.3f remote=%s time=%s\n",
		packet.Mode(),
		packet.VersionNumber(),
		packet.Stratum(),
		float64(resp.RoundTrip)/float64(time.Millisecond),
		float64(resp.CorrectionOffset)/float64(time.Millisecond),
		resp.RemoteAddr,
		resp.Time.UTC().Format(time.RFC3339Nano),
	)
	fmt.Println("DONE")
}
