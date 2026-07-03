package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"time"

	litenetlib "github.com/RedLaderDev/go-litenetlib"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9123", "UDP address to listen on")
	flag.Parse()

	conn, err := net.ListenPacket("udp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	fmt.Printf("READY %s\n", conn.LocalAddr())
	buf := make([]byte, 512)
	for {
		n, remote, err := conn.ReadFrom(buf)
		if err != nil {
			log.Fatal(err)
		}
		receive := time.Now().UTC()
		request, err := litenetlib.ParseNTPPacket(buf[:n], time.Time{})
		if err != nil {
			if errors.Is(err, litenetlib.ErrNTPPacketTooShort) {
				continue
			}
			log.Printf("invalid request from %s: %v", remote, err)
			continue
		}
		reply, err := litenetlib.NewNTPReply(request, receive, time.Now().UTC())
		if err != nil {
			log.Printf("invalid request from %s: %v", remote, err)
			continue
		}
		if _, err := conn.WriteTo(reply.Bytes(), remote); err != nil {
			log.Printf("reply to %s: %v", remote, err)
			continue
		}
		fmt.Printf("REPLY %s\n", remote)
	}
}
