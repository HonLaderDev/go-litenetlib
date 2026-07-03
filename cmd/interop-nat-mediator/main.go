package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"net"

	litenetlib "github.com/RedLaderDev/go-litenetlib"
)

type natRequest struct {
	internal *net.UDPAddr
	external *net.UDPAddr
}

func main() {
	addr := flag.String("addr", "127.0.0.1:9124", "UDP address to listen on")
	flag.Parse()

	conn, err := net.ListenPacket("udp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	module := litenetlib.NewNatPunchModule(func(data []byte, target net.Addr) error {
		_, err := conn.WriteTo(data, target)
		return err
	})
	requests := make(map[string][]natRequest)
	introduced := make(map[string]bool)

	fmt.Printf("READY %s\n", conn.LocalAddr())
	buf := make([]byte, 2048)
	for {
		n, remote, err := conn.ReadFrom(buf)
		if err != nil {
			log.Fatal(err)
		}
		packet, err := litenetlib.DecodeNatMessage(buf[:n])
		if err != nil {
			if errors.Is(err, litenetlib.ErrInvalidPacket) {
				continue
			}
			log.Printf("decode from %s: %v", remote, err)
			continue
		}
		req, ok := packet.(litenetlib.NatIntroduceRequest)
		if !ok {
			continue
		}
		external := udpAddrFromAddr(remote)
		if external == nil {
			continue
		}
		token := req.Token
		if introduced[token] {
			continue
		}
		entry := natRequest{internal: req.Internal.UDPAddr(), external: external}
		if containsEndpoint(requests[token], entry.external) {
			continue
		}
		requests[token] = append(requests[token], entry)
		fmt.Printf("REQUEST token=%s internal=%s external=%s\n", token, entry.internal, entry.external)
		if len(requests[token]) < 2 {
			continue
		}
		a := requests[token][0]
		b := requests[token][1]
		if err := module.NatIntroduce(a.internal, a.external, b.internal, b.external, token); err != nil {
			log.Printf("introduce token=%s: %v", token, err)
			continue
		}
		introduced[token] = true
		fmt.Printf("INTRODUCE token=%s\n", token)
	}
}

func containsEndpoint(requests []natRequest, target *net.UDPAddr) bool {
	for _, req := range requests {
		if req.external.String() == target.String() {
			return true
		}
	}
	return false
}

func udpAddrFromAddr(addr net.Addr) *net.UDPAddr {
	if udp, ok := addr.(*net.UDPAddr); ok {
		return &net.UDPAddr{IP: append(net.IP(nil), udp.IP...), Port: udp.Port, Zone: udp.Zone}
	}
	if addr == nil {
		return nil
	}
	udp, err := net.ResolveUDPAddr("udp", addr.String())
	if err != nil {
		return nil
	}
	return udp
}
