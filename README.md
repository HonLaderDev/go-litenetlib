# go-litenetlib

Go implementation of the LiteNetLib UDP packet format with a `net.Conn` /
`net.Listener` style API inspired by `go-raknet`.

This repository is in an active porting stage. The current implementation covers
the core API shape, LiteNetLib packet headers, connection request/accept packets,
connected UDP reads/writes, delivery-method metadata, reliable ACK handling,
fragmentation, merged packet parsing, explicit reliable merged sends, packet
layers, data reader/writer helpers, ping/pong queries, disconnect
payloads, PacketProcessor helpers, NAT message plumbing, serializers, and
introduction/punch flow helpers, plus a LiteNetLib-compatible NTP packet
parser/request helper.

## Example

```go
listener, err := litenetlib.Listen("127.0.0.1:19132")
if err != nil {
	panic(err)
}
defer listener.Close()

go func() {
	conn, err := listener.Accept()
	if err != nil {
		return
	}
	defer conn.Close()

	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err == nil {
		_, _ = conn.Write(buf[:n])
	}
}()

client, err := litenetlib.Dial("127.0.0.1:19132")
if err != nil {
	panic(err)
}
defer client.Close()

_, _ = client.Write([]byte("ping"))
```

Connection keys are configured on `Dialer`, not passed to `Dial`. For a C#
server that accepts requests with `AcceptIfKey("SomeConnectionKey")`, encode
the key as LiteNetLib connection data:

```go
w := litenetlib.NewDataWriter()
w.PutString("SomeConnectionKey")
client, err := litenetlib.Dialer{Key: w.CopyBytes()}.Dial("127.0.0.1:19132")
```

Use `(*Conn).WriteDelivery` and `(*Conn).ReadPacket` when the delivery method
or channel matters:

```go
_, err = client.WriteDelivery([]byte("state"), litenetlib.Unreliable, 0)
packet, err := client.ReadPacketEvent()
_ = packet.DeliveryMethod
_ = packet.Channel
```

Use `(*Conn).WriteMerged` to send multiple reliable payloads in one
LiteNetLib-compatible `ReliableMerged` packet:

```go
_, err = client.WriteMerged([][]byte{[]byte("one"), []byte("two")}, litenetlib.ReliableOrdered, 0)
```

Use `(*Conn).WriteDeliveryEvent` and `(*Conn).DeliveryEvents` when local
delivery confirmation matters:

```go
_, err = client.WriteDeliveryEvent([]byte("state"), litenetlib.ReliableOrdered, 0, "state-1")
evt := <-client.DeliveryEvents()
_ = evt.UserData
```

## Compatibility Status

Implemented:

- LiteNetLib packet property bit layout and connection number bits.
- LiteNetLib connect request/connect accept binary layout.
- `Listen`, `ListenConfig`, `Dial`, `Dialer`, `Listener.Accept`, and `Conn` as
  `net.Conn`.
- Basic send/receive for all `DeliveryMethod` values.
- Reliable payload fragmentation and reassembly.
- ACK bitset handling for reliable channels, including ordered receive-window
  advancement past the default 64-packet window.
- Reliable send-window backpressure that prevents new ordered/unordered
  reliable packets from outrunning the first unacknowledged sequence.
- Reliable ordered/unordered recovery under deterministic randomized loss,
  duplicate, and reordering pressure past the default ACK window and across
  sequence wrap-around.
- Reliable sequenced latest-packet recovery under deterministic randomized
  loss, duplicate, and reordering pressure across sequence wrap-around.
- Reliable ordered, unordered, and reliable sequenced recovery under variable
  resend-timing pressure where delayed originals, retransmits, and later
  packets arrive out of order.
- Reliable ordered, unordered, and reliable sequenced recovery under a broader
  randomized impairment matrix with multiple seeds, moderate/heavy
  loss/duplicate/reorder profiles, and sequence wrap-around coverage.
- Ordered, unordered, and reliable sequenced duplicate suppression across
  sequence wrap-around with deterministic reordering combinations.
- Sequenced and reliable sequenced duplicate suppression covered by a 16-seed,
  multi-channel randomized reorder/duplicate matrix across sequence
  wrap-around.
- LiteNetLib-style reliable receive-window sliding for packets that arrive one
  window ahead of the current ACK start.
- Duplicate suppression for sequenced delivery, including initial sequence zero,
  duplicate, and `ReliableSequenced` older-packet regression coverage.
- LiteNetLib-compatible `ReliableSequenced` ACK packets using the accepted
  remote sequence without an ACK bitset payload.
- Incoming LiteNetLib `Merged` and `ReliableMerged` packet parsing.
- Ordered `ReliableMerged` packets use the same receive window, ACK, and
  duplicate-suppression path as normal `ReliableOrdered` packets.
- Explicit `ReliableMerged` packet creation with `Conn.WriteMerged`.
- Local delivery events for `ReliableOrdered` and `ReliableUnordered` sends.
- CRC32C and XOR packet layers, including connected listener traffic.
- LiteNetLib-compatible disconnect packets with additional data.
- Connection rejection and peer-not-found error mapping.
- Listener-side ping replies with configurable pong data.
- Data reader/writer helpers for common primitive types, including
  LiteNetLib-compatible `PutBytesWithLength` / `GetBytesWithLength` ushort
  length-prefixed byte arrays, `PutSBytesWithLength` /
  `GetSBytesWithLength` signed byte arrays, remaining-byte peek/read and
  `TryGetBytesWithLength` position semantics, `PutLargeString` /
  `GetLargeString` int length-prefixed strings, max-length string writes and
  reads, string peek/try-read position semantics, string length overflow
  behavior, and invalid UTF-8 string rejection verified against a C# probe.
- `NetPacketProcessor` hashing, `INetSerializable`-style packet handling, and
  a reflection-style serializer for exported Go struct fields covering
  primitive values, strings, slices/arrays, nested `NetSerializable` values,
  `Guid`, `IPEndPoint`, byte/int enum-compatible values, and custom nested
  type registration.
- `NetSerializer` primitive scalar and array byte layouts are verified against
  C# LiteNetLib for bool, sbyte/byte, signed/unsigned 16/32/64-bit integers,
  float, double, and char-compatible 16-bit values.
- `NetSerializer` `Guid[]` and IPv4/IPv6 `IPEndPoint[]` byte layouts are
  verified against a C# LiteNetLib probe and matching Go byte-layout test.
- `NetSerializer` custom nested slice/list layout verified against C#
  `List<T>` output, including non-alloc deserialize reuse semantics when the Go
  slice has sufficient capacity, and C# null `List<T>` / Go nil slice
  empty-list write and read behavior.
- `RegisterNestedNetSerializable` class-style nested object and nested slice
  layouts are verified against C# LiteNetLib `RegisterNestedType(() => new T())`
  output.
- `NetSerializer` unsupported-type diagnostics are covered by Go tests and C#
  LiteNetLib probe cases for unsupported primitive lists, enum backing types,
  enum arrays/lists, dictionaries, maps, unregistered nested structs, and nil
  nested pointers.
- `NetSerializer` ignored metadata fields are covered by a C# `[IgnoreDataMember]`
  probe and matching Go `litenetlib:"-"` tag byte-layout test.
- `NetSerializer` reflection property ordering is covered by a C# probe with
  non-alphabetical property names and a matching Go declaration-order test.
- `NetSerializer` `[DataMember(Order/Name)]` metadata is covered by a C# probe
  and matching Go non-ignored tag byte-layout test, verifying LiteNetLib ignores
  that metadata for ordering and naming.
- `NetSerializer` public getter/setter filtering is covered by a C# private
  setter/get-only property probe and matching Go skipped-field byte-layout test.
- `NetSerializer(maxStringLength)` string write truncation and overlong-read
  empty-string behavior are covered by C# and matching Go byte-layout tests,
  including UTF-16 surrogate-pair truncation and overlong-read behavior.
- `NetSerializer(maxStringLength)` string-array element truncation and
  overlong-read empty-string behavior are covered by C# and matching Go
  byte-layout tests.
- `NetSerializer` null string, byte-array, int-array, and string-array
  reference behavior is covered by a C# probe and matching Go empty-value /
  empty-slice byte-layout test.
- NAT raw message plumbing plus LiteNetLib-compatible NAT introduction request,
  response, punch packet serializers, and mediator/peer introduction flow
  helpers.
- LiteNetLib-compatible NTP packet parser, request helper, and UDP client query
  helper.
- Go NTP reply builder covered by C# LiteNetLib `CreateNtpRequest`
  event-loop interop.
- Go NTP client query helper covered by a Go client against the Go NTP interop
  server.
- Bidirectional C# LiteNetLib interop matrix:
  - Go server with C# LiteNetLib client.
  - C# LiteNetLib server with Go client.
  - `ReliableOrdered`, `ReliableUnordered`, `Sequenced`,
    `ReliableSequenced`, `Unreliable`, and fragmented `ReliableOrdered`.
  - Go-generated `ReliableMerged` packets parsed by C# LiteNetLib.
  - 80-packet `ReliableOrdered` and `ReliableUnordered` burst flows in both
    directions to cover ACK window advancement, unordered duplicate suppression,
    and resend recovery beyond LiteNetLib's default window size.
  - 80-packet `ReliableSequenced` latest-packet burst flows in both directions.
  - C# LiteNetLib server-side deterministic inbound packet loss for
    `ReliableOrdered`, `ReliableUnordered`, and `ReliableSequenced` with Go
    client resend recovery.
  - C# LiteNetLib server-side periodic inbound `ReliableOrdered`,
    `ReliableUnordered`, and `ReliableSequenced` loss past the default ACK window
    with Go client send-window/latest-packet recovery.
  - C# LiteNetLib client-side periodic outbound `ReliableOrdered`,
    `ReliableUnordered`, and `ReliableSequenced` loss against the Go server,
    including reliable unordered ACK-window parity, `ReliableMerged` resends,
    80-packet burst flow, delivery events, and disconnect data.
  - UDP proxy-based packet reordering in both client-to-server and
    server-to-client directions for Go server/C# client and C# server/Go client
    interop flows, covering reliable burst traffic, unordered burst traffic,
    reliable sequenced latest-packet traffic, delivery events, merged packets,
    and disconnect data.
  - Scripted 12-case combined periodic C# packet-loss plus UDP proxy reordering
    matrix, covering `ReliableOrdered`, `ReliableUnordered`, and
    `ReliableSequenced` recovery in both Go-receiver and C#-receiver flows, with
    both-way and server-to-client reorder schedules.
  - Scripted full local interop matrix that runs both Go-server/C#-client and
    C#-server/Go-client flows across `none`, `CRC32C`, and `XOR` layers,
    rejection and peer-not-found error mapping, reconnect flows, representative
    reconnect packet-loss recovery in both directions, UDP reorder proxy flows
    in client-to-server/server-to-client/both directions, PacketProcessor
    probes, local Go NTP server probes, and local Go NAT mediator/C# peer
    probes.
  - Delivery events in both directions.
  - `none`, `CRC32C`, and `XOR` packet layers.
  - Ping/pong queries between Go and C# peers.
  - Disconnect additional data in both directions.
  - Go client reconnecting twice to the same C# LiteNetLib server and C#
    LiteNetLib client reconnecting twice to the same Go server, including
    reliable round trips, disconnect additional data, and representative
    `ReliableOrdered`, `ReliableUnordered`, and `ReliableSequenced` packet-loss
    recovery in both directions.
  - C# connection rejection and peer-not-found responses mapped to Go errors.
  - PacketProcessor `WriteNetSerializable` and reflection `Write<T>` byte
    layouts verified against a C# LiteNetLib probe, including `Guid`,
    `IPEndPoint`, byte/int enum payloads, custom nested type registration, and
    custom nested `List<T>` mutation and null-list empty-value semantics.
  - C# LiteNetLib data helper probes for length-prefixed byte/sbyte arrays,
    remaining-byte peek/read position semantics, and
    `TryGetBytesWithLength` failed-read rollback.
  - C# LiteNetLib `PutLargeString` / `GetLargeString` byte layout, empty and
    negative-length read behavior, and invalid UTF-8 rejection.
  - C# LiteNetLib `GetString(maxLength)`, `PeekString`, and `TryGetString`
    behavior, including UTF-16 code-unit length checks, failed-read rollback,
    and invalid UTF-8 error position.
  - C# LiteNetLib `Put(string, maxLength)` truncation byte layout and
    surrogate-pair truncation failure behavior with matching Go
    `PutStringMax` tests.
  - C# LiteNetLib primitive scalar and primitive-array serializer layouts for
    bool, sbyte/byte, signed/unsigned 16/32/64-bit integers, float, double, and
    char-compatible 16-bit values.
  - C# LiteNetLib `Guid[]` and IPv4/IPv6 `IPEndPoint[]` serializer layouts with
    matching Go byte-layout tests.
  - C# LiteNetLib class-style nested `INetSerializable` serializer layouts with
    matching Go `RegisterNestedNetSerializable` byte-layout tests.
  - C# LiteNetLib `PutBytesWithLength` byte-array layout with matching Go
    writer/reader byte-layout tests.
  - C# LiteNetLib oversized string `OverflowException` behavior with matching Go
    `PutString` overflow tests.
  - C# LiteNetLib invalid UTF-8 string `DecoderFallbackException` behavior with
    matching Go `DataReader.String` rejection tests.
  - C# LiteNetLib unsupported `NetSerializer` diagnostics for `List<int>`,
    `long`-backed enum properties, enum array/list properties, and dictionary
    properties.
  - C# `[IgnoreDataMember]`, ignored `[DataMember(Order/Name)]`, private
    setter/get-only filtering, `NetSerializer(maxStringLength)` including
    UTF-16 surrogate-pair behavior, Go `litenetlib:"-"`, and Go non-ignored tag
    byte layouts.
  - C# `NetSerializer(maxStringLength)` string arrays and null string/array
    references with matching Go byte layouts and empty-value read behavior.
  - C# reflection property ordering and Go struct declaration-order byte layout.
  - Go NAT mediator introduces two C# LiteNetLib NAT peers and both peers
    receive external punch success events.
  - C# LiteNetLib `NetManager.CreateNtpRequest` receives and validates a Go
    generated NTP server response.

Still pending for full LiteNetLib parity:

- Broader ReliableChannel parity under additional live/interoperability resend
  timing, packet-loss, and reordering schedules beyond the current Go-only
  multi-profile matrix and scripted C# representative coverage.
- Larger sequenced duplicate-suppression matrices beyond the current 16-seed,
  multi-channel randomized reordering and sequence wrap coverage.
- Larger C# LiteNetLib interop matrix beyond the current scripted full local
  matrix and combined loss+reordering schedules, plus NAT behavior under
  non-local network topologies.
- Broader live NTP behavior matrix against public/real NTP servers.
- Wider `NetSerializer` parity for additional C# metadata or reflection edge
  cases beyond `IgnoreDataMember`, ignored `DataMember`, public accessor
  filtering, max string length, null references, declaration ordering, and
  special built-in array probes.

## Interop Tests

Run the Go test suite:

```sh
go test ./...
```

Run C# LiteNetLib client against the Go server:

```sh
./interop/run_go_server_csharp_client.sh
```

Run Go client against a C# LiteNetLib server:

```sh
./interop/run_csharp_server_go_client.sh
```

Run Go client reconnects against the same C# LiteNetLib server:

```sh
SERVER_MODE=reconnect CLIENT_MODE=reconnect ./interop/run_csharp_server_go_client.sh
SERVER_MODE=reconnect CLIENT_MODE=reconnect SERVER_LAYER=drop-reliable-ordered-inbound:2 CLIENT_LAYER=none ./interop/run_csharp_server_go_client.sh
SERVER_MODE=reconnect-unordered CLIENT_MODE=reconnect-unordered SERVER_LAYER=drop-reliable-unordered-inbound:2 CLIENT_LAYER=none ./interop/run_csharp_server_go_client.sh
SERVER_MODE=reconnect-reliable-sequenced CLIENT_MODE=reconnect-reliable-sequenced SERVER_LAYER=drop-reliable-sequenced-inbound:2 CLIENT_LAYER=none ./interop/run_csharp_server_go_client.sh
```

Run C# LiteNetLib client reconnects against the same Go server:

```sh
SERVER_MODE=reconnect CLIENT_MODE=reconnect CLIENT_LAYER=drop-every-reliable-ordered-outbound:1:1 ./interop/run_go_server_csharp_client.sh
SERVER_MODE=reconnect-unordered CLIENT_MODE=reconnect-unordered CLIENT_LAYER=drop-every-reliable-unordered-outbound:1:1 ./interop/run_go_server_csharp_client.sh
SERVER_MODE=reconnect-reliable-sequenced CLIENT_MODE=reconnect-reliable-sequenced CLIENT_LAYER=drop-every-reliable-sequenced-outbound:1:1 ./interop/run_go_server_csharp_client.sh
```

Run Go client against a C# LiteNetLib server that drops the first six inbound
reliable packets for a selected method:

```sh
SERVER_LAYER=drop-reliable-ordered-inbound:6 CLIENT_LAYER=none ./interop/run_csharp_server_go_client.sh
SERVER_LAYER=drop-reliable-unordered-inbound:6 CLIENT_LAYER=none ./interop/run_csharp_server_go_client.sh
SERVER_LAYER=drop-reliable-sequenced-inbound:6 CLIENT_LAYER=none ./interop/run_csharp_server_go_client.sh
```

Run Go client against a C# LiteNetLib server that periodically drops inbound
reliable packets until the selected observation limit:

```sh
SERVER_LAYER=drop-every-reliable-ordered-inbound:3:96 CLIENT_LAYER=none ./interop/run_csharp_server_go_client.sh
SERVER_LAYER=drop-every-reliable-unordered-inbound:3:96 CLIENT_LAYER=none ./interop/run_csharp_server_go_client.sh
SERVER_LAYER=drop-every-reliable-sequenced-inbound:3:96 CLIENT_LAYER=none ./interop/run_csharp_server_go_client.sh
```

Run C# LiteNetLib client against a Go server while periodically dropping
outbound C# reliable packets:

```sh
SERVER_LAYER=none CLIENT_LAYER=drop-every-reliable-ordered-outbound:5:96 ./interop/run_go_server_csharp_client.sh
SERVER_LAYER=none CLIENT_LAYER=drop-every-reliable-unordered-outbound:3:96 ./interop/run_go_server_csharp_client.sh
SERVER_LAYER=none CLIENT_LAYER=drop-every-reliable-sequenced-outbound:3:96 ./interop/run_go_server_csharp_client.sh
```

Run C#/Go interop through the UDP reorder proxy:

```sh
REORDER_DIRECTION=client-to-server ./interop/run_go_server_csharp_client_reordered.sh
REORDER_DIRECTION=server-to-client ./interop/run_go_server_csharp_client_reordered.sh
REORDER_DIRECTION=client-to-server ./interop/run_csharp_server_go_client_reordered.sh
REORDER_DIRECTION=server-to-client ./interop/run_csharp_server_go_client_reordered.sh
```

Run the scripted combined periodic loss plus UDP reorder proxy matrix:

```sh
./interop/run_combined_loss_reorder_matrix.sh
```

Run the scripted full local interop matrix. By default this includes the
combined loss+reorder matrix; set `RUN_COMBINED_LOSS_REORDER=0` for a faster
local smoke pass:

```sh
./interop/run_full_local_interop_matrix.sh
RUN_COMBINED_LOSS_REORDER=0 ./interop/run_full_local_interop_matrix.sh
```

Run individual representative combined periodic loss plus UDP reorder proxy
interop cases:

```sh
SERVER_LAYER=drop-every-reliable-ordered-inbound:3:96 CLIENT_LAYER=none REORDER_DIRECTION=client-to-server ./interop/run_csharp_server_go_client_reordered.sh
SERVER_LAYER=drop-every-reliable-unordered-inbound:3:96 CLIENT_LAYER=none REORDER_DIRECTION=client-to-server ./interop/run_csharp_server_go_client_reordered.sh
SERVER_LAYER=drop-every-reliable-sequenced-inbound:3:96 CLIENT_LAYER=none REORDER_DIRECTION=client-to-server ./interop/run_csharp_server_go_client_reordered.sh
SERVER_LAYER=none CLIENT_LAYER=drop-every-reliable-ordered-outbound:5:96 REORDER_DIRECTION=client-to-server ./interop/run_go_server_csharp_client_reordered.sh
SERVER_LAYER=none CLIENT_LAYER=drop-every-reliable-unordered-outbound:3:96 REORDER_DIRECTION=client-to-server ./interop/run_go_server_csharp_client_reordered.sh
SERVER_LAYER=none CLIENT_LAYER=drop-every-reliable-sequenced-outbound:3:96 REORDER_DIRECTION=client-to-server ./interop/run_go_server_csharp_client_reordered.sh
SERVER_LAYER=none CLIENT_LAYER=drop-every-reliable-ordered-outbound:5:96 REORDER_DIRECTION=server-to-client ./interop/run_go_server_csharp_client_reordered.sh
```

Run the PacketProcessor byte-layout probe:

```sh
dotnet run --project interop/csharp/PacketProcessorProbe/PacketProcessorProbe.csproj --no-restore
```

Run the C# LiteNetLib NTP client against the Go NTP interop server:

```sh
./interop/run_go_ntp_server_csharp_client.sh
```

Run the Go NTP client helper against the Go NTP interop server:

```sh
./interop/run_go_ntp_server_go_client.sh
```

Run two C# LiteNetLib NAT peers through the Go NAT mediator:

```sh
./interop/run_go_nat_mediator_csharp_peers.sh
```
