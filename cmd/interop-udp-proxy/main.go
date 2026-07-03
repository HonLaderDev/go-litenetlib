package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"sync"
	"time"
)

func main() {
	listenAddr := flag.String("listen", "127.0.0.1:9050", "UDP address to listen on")
	targetAddr := flag.String("target", "127.0.0.1:9051", "upstream UDP target address")
	direction := flag.String("direction", "client-to-server", "reorder direction: client-to-server, server-to-client, both, none")
	every := flag.Int("every", 3, "delay every Nth datagram in the selected direction")
	limit := flag.Int("limit", 128, "maximum selected datagrams to inspect; 0 means unlimited")
	skip := flag.Int("skip", 0, "selected datagrams to skip before applying delay")
	delay := flag.Duration("delay", 15*time.Millisecond, "delay applied to selected datagrams")
	flag.Parse()

	if *every <= 0 {
		log.Fatal("every must be positive")
	}
	target, err := net.ResolveUDPAddr("udp", *targetAddr)
	if err != nil {
		log.Fatal(err)
	}
	conn, err := net.ListenPacket("udp", *listenAddr)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	p := &proxy{
		conn:      conn,
		target:    target,
		direction: *direction,
		every:     *every,
		limit:     *limit,
		skip:      *skip,
		delay:     *delay,
	}
	fmt.Printf("READY %s -> %s\n", conn.LocalAddr(), target)
	p.run()
}

type proxy struct {
	conn      net.PacketConn
	target    net.Addr
	direction string
	every     int
	limit     int
	skip      int
	delay     time.Duration

	mu         sync.Mutex
	client     net.Addr
	clientSeen int
	serverSeen int
}

func (p *proxy) run() {
	buf := make([]byte, 64*1024)
	for {
		n, addr, err := p.conn.ReadFrom(buf)
		if err != nil {
			log.Fatal(err)
		}
		data := append([]byte(nil), buf[:n]...)
		to, dir := p.route(addr)
		if to == nil {
			continue
		}
		if p.shouldDelay(dir) {
			go p.delayedWrite(data, to)
			continue
		}
		if _, err := p.conn.WriteTo(data, to); err != nil {
			log.Printf("forward %s to %s: %v", dir, to, err)
		}
	}
}

func (p *proxy) route(from net.Addr) (net.Addr, string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if sameAddr(from, p.target) {
		if p.client == nil {
			return nil, "server-to-client"
		}
		return p.client, "server-to-client"
	}
	p.client = from
	return p.target, "client-to-server"
}

func (p *proxy) shouldDelay(dir string) bool {
	if p.direction != "both" && p.direction != dir {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var seen *int
	if dir == "client-to-server" {
		seen = &p.clientSeen
	} else {
		seen = &p.serverSeen
	}
	*seen++
	if *seen <= p.skip {
		return false
	}
	inspected := *seen - p.skip
	if p.limit > 0 && inspected > p.limit {
		return false
	}
	if inspected%p.every != 0 {
		return false
	}
	fmt.Printf("DELAY direction=%s seen=%d inspected=%d delay=%s\n", dir, *seen, inspected, p.delay)
	return true
}

func (p *proxy) delayedWrite(data []byte, to net.Addr) {
	time.Sleep(p.delay)
	if _, err := p.conn.WriteTo(data, to); err != nil {
		log.Printf("delayed forward to %s: %v", to, err)
	}
}

func sameAddr(a, b net.Addr) bool {
	if a == nil || b == nil {
		return false
	}
	return a.Network() == b.Network() && a.String() == b.String()
}
