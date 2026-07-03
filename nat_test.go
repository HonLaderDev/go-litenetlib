package litenetlib

import (
	"encoding/hex"
	"net"
	"reflect"
	"testing"
)

func TestNatIntroduceRequestMatchesLiteNetLib(t *testing.T) {
	packet := NatIntroduceRequest{
		Internal: IPEndPoint{IP: net.IPv4(10, 1, 2, 3), Port: 10001},
		Token:    "nat-token",
	}
	data, err := EncodeNatIntroduceRequest(packet)
	if err != nil {
		t.Fatal(err)
	}
	assertHexBytes(t, data, "1188BE1026BFB1669C000A01020311270A006E61742D746F6B656E")

	got, err := DecodeNatMessage(data)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, packet) {
		t.Fatalf("packet = %+v want %+v", got, packet)
	}
}

func TestNatIntroduceResponseMatchesLiteNetLib(t *testing.T) {
	packet := NatIntroduceResponse{
		Internal: IPEndPoint{IP: net.IPv4(10, 1, 2, 3), Port: 10001},
		External: IPEndPoint{IP: net.IPv4(203, 0, 113, 9), Port: 20002},
		Token:    "nat-token",
	}
	data, err := EncodeNatIntroduceResponse(packet)
	if err != nil {
		t.Fatal(err)
	}
	assertHexBytes(t, data, "1144DBCBFBC9229161000A010203112700CB007109224E0A006E61742D746F6B656E")

	got, err := DecodeNatMessage(data)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, packet) {
		t.Fatalf("packet = %+v want %+v", got, packet)
	}
}

func TestNatPunchMatchesLiteNetLib(t *testing.T) {
	packet := NatPunch{
		Token:      "nat-token",
		IsExternal: true,
	}
	data, err := EncodeNatPunch(packet)
	if err != nil {
		t.Fatal(err)
	}
	assertHexBytes(t, data, "114A4F5C2E7984F8D20A006E61742D746F6B656E01")

	got, err := DecodeNatMessage(data)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, packet) {
		t.Fatalf("packet = %+v want %+v", got, packet)
	}
}

func TestNatPunchModuleIntroductionFlow(t *testing.T) {
	const token = "room-1"
	hostInternal := udpAddr("10.0.0.10:10010")
	hostExternal := udpAddr("203.0.113.10:20010")
	clientInternal := udpAddr("10.0.0.20:10020")
	clientExternal := udpAddr("203.0.113.20:20020")
	mediatorAddr := udpAddr("203.0.113.1:30000")

	network := newNatTestNetwork()
	mediator := network.module(mediatorAddr)
	host := network.module(hostExternal)
	client := network.module(clientExternal)
	network.alias(hostInternal, host)
	network.alias(clientInternal, client)

	mediatorEvents := &natTestListener{}
	hostEvents := &natTestListener{}
	clientEvents := &natTestListener{}
	mediator.Init(mediatorEvents)
	host.Init(hostEvents)
	client.Init(clientEvents)

	if err := host.SendNatIntroduceRequest(NatIntroduceRequest{
		Internal: endpointFromUDPAddr(hostInternal),
		Token:    token,
	}, mediatorAddr); err != nil {
		t.Fatal(err)
	}
	if err := client.SendNatIntroduceRequest(NatIntroduceRequest{
		Internal: endpointFromUDPAddr(clientInternal),
		Token:    token,
	}, mediatorAddr); err != nil {
		t.Fatal(err)
	}
	if len(mediatorEvents.requests) != 2 {
		t.Fatalf("mediator requests = %d want 2", len(mediatorEvents.requests))
	}
	hostReq := mediatorEvents.requests[0]
	clientReq := mediatorEvents.requests[1]
	if err := mediator.NatIntroduce(hostReq.local, hostReq.remote, clientReq.local, clientReq.remote, token); err != nil {
		t.Fatal(err)
	}

	assertNatSuccesses(t, hostEvents.successes, token)
	assertNatSuccesses(t, clientEvents.successes, token)
}

func assertHexBytes(t *testing.T, got []byte, wantHex string) {
	t.Helper()
	want, err := hex.DecodeString(wantHex)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("bytes = %X want %X", got, want)
	}
}

type natTestNetwork struct {
	modules map[string]*NatPunchModule
	locals  map[*NatPunchModule]*net.UDPAddr
}

func newNatTestNetwork() *natTestNetwork {
	return &natTestNetwork{
		modules: make(map[string]*NatPunchModule),
		locals:  make(map[*NatPunchModule]*net.UDPAddr),
	}
}

func (n *natTestNetwork) module(local *net.UDPAddr) *NatPunchModule {
	var module *NatPunchModule
	module = NewNatPunchModule(func(data []byte, target net.Addr) error {
		peer := n.modules[target.String()]
		if peer == nil {
			return nil
		}
		return peer.ProcessMessage(data, n.locals[module])
	})
	n.modules[local.String()] = module
	n.locals[module] = local
	return module
}

func (n *natTestNetwork) alias(addr *net.UDPAddr, module *NatPunchModule) {
	n.modules[addr.String()] = module
}

type natRequestEvent struct {
	local  *net.UDPAddr
	remote *net.UDPAddr
	token  string
}

type natSuccessEvent struct {
	target *net.UDPAddr
	typ    NatAddressType
	token  string
}

type natTestListener struct {
	requests  []natRequestEvent
	successes []natSuccessEvent
}

func (l *natTestListener) OnNatIntroductionRequest(local, remote *net.UDPAddr, token string) {
	l.requests = append(l.requests, natRequestEvent{local: local, remote: remote, token: token})
}

func (l *natTestListener) OnNatIntroductionSuccess(target *net.UDPAddr, typ NatAddressType, token string) {
	l.successes = append(l.successes, natSuccessEvent{target: target, typ: typ, token: token})
}

func assertNatSuccesses(t *testing.T, successes []natSuccessEvent, token string) {
	t.Helper()
	if len(successes) != 2 {
		t.Fatalf("successes = %d want 2", len(successes))
	}
	seen := map[NatAddressType]bool{}
	for _, success := range successes {
		if success.target == nil {
			t.Fatal("success target is nil")
		}
		if success.token != token {
			t.Fatalf("success token = %q want %q", success.token, token)
		}
		seen[success.typ] = true
	}
	if !seen[NatAddressInternal] || !seen[NatAddressExternal] {
		t.Fatalf("success types = %v want internal and external", seen)
	}
}

func udpAddr(address string) *net.UDPAddr {
	addr, err := net.ResolveUDPAddr("udp", address)
	if err != nil {
		panic(err)
	}
	return addr
}
