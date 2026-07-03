using LiteNetLib;
using LiteNetLib.Layers;
using LiteNetLib.Utils;
using System.Net;
using System.Net.Sockets;

static string Repeat(char ch, int count) => new(ch, count);

var scenarios = new[]
{
    new { Name = "reliable-ordered", Method = DeliveryMethod.ReliableOrdered, Channel = (byte)0, Text = "go:reliable-ordered", Reply = "csharp:reliable-ordered" },
    new { Name = "reliable-unordered", Method = DeliveryMethod.ReliableUnordered, Channel = (byte)1, Text = "go:reliable-unordered", Reply = "csharp:reliable-unordered" },
    new { Name = "sequenced", Method = DeliveryMethod.Sequenced, Channel = (byte)2, Text = "go:sequenced", Reply = "csharp:sequenced" },
    new { Name = "reliable-sequenced", Method = DeliveryMethod.ReliableSequenced, Channel = (byte)3, Text = "go:reliable-sequenced", Reply = "csharp:reliable-sequenced" },
    new { Name = "unreliable", Method = DeliveryMethod.Unreliable, Channel = (byte)0, Text = "go:unreliable", Reply = "csharp:unreliable" },
    new { Name = "fragmented", Method = DeliveryMethod.ReliableOrdered, Channel = (byte)0, Text = "go:" + Repeat('y', 2864), Reply = "csharp:fragmented" },
};

var port = args.Length > 0 ? int.Parse(args[0]) : 9051;
var key = args.Length > 1 ? args[1] : "test_server";
var layerName = args.Length > 2 ? args[2] : "none";
var mode = args.Length > 3 ? args[3] : "normal";
const int BurstCount = 64 + 16;

if (mode == "peer-not-found")
{
    RunPeerNotFoundResponder(port, layerName);
    return;
}
if (mode.StartsWith("reconnect", StringComparison.Ordinal))
{
    RunReconnectServer(port, key, layerName, mode);
    return;
}

var listener = new EventBasedNetListener();
var server = new NetManager(listener, MakeLayer(layerName));
server.ChannelsCount = 4;
var receiveIndex = 0;
var burstReceiveIndex = 0;
var unorderedBurstReceiveIndex = 0;
var reliableSequencedBurstSeen = false;
var mergedIndex = 0;
var failed = false;
var disconnectSent = false;
NetPeer? disconnectPeer = null;
DateTime disconnectAt = DateTime.MaxValue;
var mergedTexts = new[] { "go:merged:one", "go:merged:two" };
var mergedReplies = new[] { "csharp:merged:one", "csharp:merged:two" };
var unorderedBurstSeen = new bool[BurstCount];
var deliveryReceiveSeen = false;
var deliveryEventSeen = false;

void SendDisconnectIfReady()
{
    if (disconnectSent || disconnectPeer == null || DateTime.UtcNow < disconnectAt)
        return;

    var disconnectWriter = new NetDataWriter();
    disconnectWriter.Put("csharp:disconnect");
    disconnectPeer.Disconnect(disconnectWriter);
    disconnectSent = true;
}

void ArmDisconnect(NetPeer peer)
{
    if (!deliveryReceiveSeen || !deliveryEventSeen || disconnectPeer != null)
        return;
    disconnectPeer = peer;
    disconnectAt = DateTime.UtcNow.AddMilliseconds(500);
}

listener.ConnectionRequestEvent += request =>
{
    if (mode == "reject")
        request.RejectForce(new byte[] { 1 });
    else
        request.AcceptIfKey(key);
};

listener.NetworkReceiveEvent += (peer, reader, channel, method) =>
{
    if (receiveIndex == scenarios.Length && burstReceiveIndex < BurstCount)
    {
        var burstText = reader.GetString();
        Console.WriteLine($"RECV scenario=burst method={(byte)method} channel={channel} len={burstText.Length}");
        var expected = $"go:burst:{burstReceiveIndex:00}";
        if (method != DeliveryMethod.ReliableOrdered || channel != 0 || burstText != expected)
        {
            Console.Error.WriteLine($"Burst mismatch index={burstReceiveIndex} method={(byte)method} channel={channel} data={burstText}");
            failed = true;
            reader.Recycle();
            return;
        }

        var burstWriter = new NetDataWriter();
        burstWriter.Put($"csharp:burst:{burstReceiveIndex:00}");
        peer.Send(burstWriter, (byte)0, DeliveryMethod.ReliableOrdered);
        burstReceiveIndex++;
        reader.Recycle();
        if (burstReceiveIndex == BurstCount)
            Console.WriteLine($"BURST recv={burstReceiveIndex}");
        return;
    }

    if (receiveIndex == scenarios.Length && burstReceiveIndex == BurstCount && unorderedBurstReceiveIndex < BurstCount)
    {
        var burstText = reader.GetString();
        Console.WriteLine($"RECV scenario=unordered-burst method={(byte)method} channel={channel} len={burstText.Length}");
        var index = ParseIndexedText("go:unordered-burst:", burstText);
        if (method != DeliveryMethod.ReliableUnordered || channel != 1 || index < 0 || index >= BurstCount || unorderedBurstSeen[index])
        {
            Console.Error.WriteLine($"Unordered burst mismatch index={unorderedBurstReceiveIndex} method={(byte)method} channel={channel} data={burstText}");
            failed = true;
            reader.Recycle();
            return;
        }

        unorderedBurstSeen[index] = true;
        unorderedBurstReceiveIndex++;
        var burstWriter = new NetDataWriter();
        burstWriter.Put($"csharp:unordered-burst:{index:00}");
        peer.Send(burstWriter, (byte)1, DeliveryMethod.ReliableUnordered);
        reader.Recycle();
        if (unorderedBurstReceiveIndex == BurstCount)
            Console.WriteLine($"UNORDERED_BURST recv={unorderedBurstReceiveIndex}");
        return;
    }

    if (receiveIndex == scenarios.Length && burstReceiveIndex == BurstCount && unorderedBurstReceiveIndex == BurstCount && !reliableSequencedBurstSeen)
    {
        var burstText = reader.GetString();
        Console.WriteLine($"RECV scenario=reliable-sequenced-burst method={(byte)method} channel={channel} len={burstText.Length}");
        var index = ParseIndexedText("go:reliable-sequenced-burst:", burstText);
        if (method != DeliveryMethod.ReliableSequenced || channel != 3 || index < 0 || index >= BurstCount)
        {
            Console.Error.WriteLine($"Reliable sequenced burst mismatch method={(byte)method} channel={channel} data={burstText}");
            failed = true;
            reader.Recycle();
            return;
        }

        reader.Recycle();
        if (index != BurstCount - 1)
            return;

        reliableSequencedBurstSeen = true;
        var burstWriter = new NetDataWriter();
        burstWriter.Put($"csharp:reliable-sequenced-burst:{index:00}");
        peer.Send(burstWriter, (byte)3, DeliveryMethod.ReliableSequenced);
        Console.WriteLine("RELIABLE_SEQUENCED_BURST recv=1");
        return;
    }

    if (mergedIndex == mergedTexts.Length)
    {
        var deliveryText = reader.GetString();
        Console.WriteLine($"RECV scenario=delivery-event method={(byte)method} channel={channel} len={deliveryText.Length}");
        if (deliveryReceiveSeen || method != DeliveryMethod.ReliableOrdered || channel != 0 || deliveryText != "go:delivery-event")
        {
            Console.Error.WriteLine($"Delivery-event receive mismatch method={(byte)method} channel={channel} data={deliveryText}");
            failed = true;
            reader.Recycle();
            return;
        }
        deliveryReceiveSeen = true;
        reader.Recycle();
        ArmDisconnect(peer);
        return;
    }

    if (receiveIndex == scenarios.Length)
    {
        var mergedText = reader.GetString();
        Console.WriteLine($"RECV scenario=merged method={(byte)method} channel={channel} len={mergedText.Length}");
        if (mergedIndex >= mergedTexts.Length || method != DeliveryMethod.ReliableOrdered || channel != 0 || mergedText != mergedTexts[mergedIndex])
        {
            Console.Error.WriteLine($"Merged mismatch index={mergedIndex} method={(byte)method} channel={channel} data={mergedText}");
            failed = true;
            reader.Recycle();
            return;
        }

        var mergedWriter = new NetDataWriter();
        mergedWriter.Put(mergedReplies[mergedIndex]);
        peer.Send(mergedWriter, channel, method);
        mergedIndex++;
        reader.Recycle();

        if (mergedIndex == mergedTexts.Length)
        {
            var deliveryWriter = new NetDataWriter();
            deliveryWriter.Put("csharp:delivery-event");
            peer.SendWithDeliveryEvent(deliveryWriter, (byte)0, DeliveryMethod.ReliableOrdered, "csharp-delivery-id");
        }
        return;
    }

    var scenario = scenarios[receiveIndex++];
    var text = reader.GetString();
    Console.WriteLine($"RECV scenario={scenario.Name} method={(byte)method} channel={channel} len={text.Length}");
    if (method != scenario.Method || channel != scenario.Channel || text != scenario.Text)
    {
        Console.Error.WriteLine($"Mismatch scenario={scenario.Name} method={(byte)method} channel={channel} data-len={text.Length}");
        failed = true;
        reader.Recycle();
        return;
    }

    var writer = new NetDataWriter();
    writer.Put(scenario.Reply);
    peer.Send(writer, channel, method);
    reader.Recycle();
};

listener.DeliveryEvent += (peer, userData) =>
{
    Console.WriteLine($"DELIVERED userData={userData}");
    if ((string)userData != "csharp-delivery-id")
    {
        Console.Error.WriteLine($"Delivery event mismatch userData={userData}");
        failed = true;
        return;
    }
    deliveryEventSeen = true;
    ArmDisconnect(peer);
};

listener.PeerDisconnectedEvent += (peer, info) =>
{
    if (receiveIndex < scenarios.Length)
    {
        Console.Error.WriteLine($"DISCONNECT reason={info.Reason}");
        failed = true;
    }
};

if (!server.Start(port))
{
    Console.Error.WriteLine("failed to start server");
    Environment.Exit(2);
}

Console.WriteLine($"READY 127.0.0.1:{port}");
if (mode == "reject")
{
    var rejectDeadline = DateTime.UtcNow.AddSeconds(5);
    while (DateTime.UtcNow < rejectDeadline)
    {
        server.PollEvents();
        Thread.Sleep(15);
    }
    server.Stop();
    Console.WriteLine("DONE");
    return;
}

var deadline = DateTime.UtcNow.AddSeconds(30);
while (DateTime.UtcNow < deadline && (receiveIndex < scenarios.Length || burstReceiveIndex < BurstCount || unorderedBurstReceiveIndex < BurstCount || !reliableSequencedBurstSeen || mergedIndex < mergedTexts.Length || !deliveryReceiveSeen || !deliveryEventSeen) && !failed)
{
    server.PollEvents();
    SendDisconnectIfReady();
    Thread.Sleep(15);
}

var postDeadline = DateTime.UtcNow.AddSeconds(2);
while (DateTime.UtcNow < postDeadline)
{
    server.PollEvents();
    SendDisconnectIfReady();
    Thread.Sleep(15);
}

server.Stop();

if (failed || receiveIndex != scenarios.Length || burstReceiveIndex != BurstCount || unorderedBurstReceiveIndex != BurstCount || !reliableSequencedBurstSeen || mergedIndex != mergedTexts.Length || !deliveryReceiveSeen || !deliveryEventSeen || !disconnectSent)
{
    Console.Error.WriteLine($"server completed {receiveIndex}/{scenarios.Length} scenarios burst={burstReceiveIndex}/{BurstCount} unorderedBurst={unorderedBurstReceiveIndex}/{BurstCount} reliableSequencedBurst={reliableSequencedBurstSeen} merged={mergedIndex}/{mergedTexts.Length} deliveryReceive={deliveryReceiveSeen} deliveryEvent={deliveryEventSeen} disconnect={disconnectSent}");
    Environment.Exit(3);
}

Console.WriteLine("DONE");

static int ParseIndexedText(string prefix, string text)
{
    if (!text.StartsWith(prefix, StringComparison.Ordinal))
        return -1;
    return int.TryParse(text[prefix.Length..], out var index) ? index : -1;
}

static PacketLayerBase? MakeLayer(string name)
{
    if (name == "" || name == "none")
        return null;
    if (name == "crc32c")
        return new Crc32cLayer();
    if (name == "xor")
        return new XorEncryptLayer("interop-key");
    if (name.StartsWith("drop-reliable-ordered-inbound:", StringComparison.Ordinal))
    {
        var countText = name["drop-reliable-ordered-inbound:".Length..];
        return new DropReliableInboundLayer("reliable-ordered", 2, int.Parse(countText));
    }
    if (name.StartsWith("drop-reliable-unordered-inbound:", StringComparison.Ordinal))
    {
        var countText = name["drop-reliable-unordered-inbound:".Length..];
        return new DropReliableInboundLayer("reliable-unordered", 0, int.Parse(countText));
    }
    if (name.StartsWith("drop-reliable-sequenced-inbound:", StringComparison.Ordinal))
    {
        var countText = name["drop-reliable-sequenced-inbound:".Length..];
        return new DropReliableInboundLayer("reliable-sequenced", 3, int.Parse(countText));
    }
    if (name.StartsWith("drop-every-reliable-ordered-inbound:", StringComparison.Ordinal))
    {
        var parts = name["drop-every-reliable-ordered-inbound:".Length..].Split(':');
        if (parts.Length != 2)
            throw new ArgumentException($"invalid packet layer {name}");
        return new DropEveryReliableInboundLayer("reliable-ordered", 2, int.Parse(parts[0]), int.Parse(parts[1]));
    }
    if (name.StartsWith("drop-every-reliable-unordered-inbound:", StringComparison.Ordinal))
    {
        var parts = name["drop-every-reliable-unordered-inbound:".Length..].Split(':');
        if (parts.Length != 2)
            throw new ArgumentException($"invalid packet layer {name}");
        return new DropEveryReliableInboundLayer("reliable-unordered", 0, int.Parse(parts[0]), int.Parse(parts[1]));
    }
    if (name.StartsWith("drop-every-reliable-sequenced-inbound:", StringComparison.Ordinal))
    {
        var parts = name["drop-every-reliable-sequenced-inbound:".Length..].Split(':');
        if (parts.Length != 2)
            throw new ArgumentException($"invalid packet layer {name}");
        return new DropEveryReliableInboundLayer("reliable-sequenced", 3, int.Parse(parts[0]), int.Parse(parts[1]));
    }
    throw new ArgumentException($"unknown packet layer {name}");
}

static void RunPeerNotFoundResponder(int port, string layerName)
{
    using var udp = new UdpClient(new IPEndPoint(IPAddress.Loopback, port));
    udp.Client.ReceiveTimeout = 10000;
    Console.WriteLine($"READY 127.0.0.1:{port}");

    var remote = new IPEndPoint(IPAddress.Any, 0);
    byte[] request;
    try
    {
        request = udp.Receive(ref remote);
    }
    catch (SocketException)
    {
        Console.Error.WriteLine("peer-not-found responder timed out");
        Environment.Exit(4);
        return;
    }

    var layer = MakeLayer(layerName);
    var requestLength = request.Length;
    layer?.ProcessInboundPacket(ref remote, ref request, ref requestLength);
    if (requestLength <= 0)
    {
        Console.Error.WriteLine("invalid request");
        Environment.Exit(5);
        return;
    }

    var response = new byte[16];
    response[0] = 15;
    var offset = 0;
    var responseLength = 1;
    layer?.ProcessOutBoundPacket(ref remote, ref response, ref offset, ref responseLength);
    udp.Send(response, responseLength, remote);
    Console.WriteLine("DONE");
}

static (DeliveryMethod Method, byte Channel) ReconnectDelivery(string mode)
{
    return mode switch
    {
        "reconnect-unordered" => (DeliveryMethod.ReliableUnordered, (byte)1),
        "reconnect-reliable-sequenced" => (DeliveryMethod.ReliableSequenced, (byte)3),
        _ => (DeliveryMethod.ReliableOrdered, (byte)0),
    };
}

static void RunReconnectServer(int port, string key, string layerName, string mode)
{
    var listener = new EventBasedNetListener();
    var server = new NetManager(listener, MakeLayer(layerName));
    server.ChannelsCount = 4;
    var failed = false;
    var nextSession = 0;
    var received = new bool[2];
    var delivery = ReconnectDelivery(mode);

    listener.ConnectionRequestEvent += request =>
    {
        Console.WriteLine("RECONNECT_REQUEST");
        var peer = request.AcceptIfKey(key);
        Console.WriteLine($"RECONNECT_ACCEPT accepted={peer != null}");
    };

    listener.NetworkReceiveEvent += (peer, reader, channel, method) =>
    {
        var session = nextSession;
        var text = reader.GetString();
        Console.WriteLine($"RECONNECT_RECV session={session} method={(byte)method} channel={channel} data={text}");
        var expected = $"go:reconnect:{session}";
        if (session >= received.Length || method != delivery.Method || channel != delivery.Channel || text != expected)
        {
            Console.Error.WriteLine($"Reconnect receive mismatch session={session} method={(byte)method} channel={channel} data={text}");
            failed = true;
            reader.Recycle();
            return;
        }

        received[session] = true;
        var writer = new NetDataWriter();
        writer.Put($"csharp:reconnect:{session}");
        peer.Send(writer, delivery.Channel, delivery.Method);
        reader.Recycle();
    };

    listener.PeerDisconnectedEvent += (peer, info) =>
    {
        var session = nextSession;
        var text = info.AdditionalData.GetString();
        Console.WriteLine($"RECONNECT_DISCONNECT session={session} reason={info.Reason} data={text}");
        if (session >= received.Length || !received[session] || text != $"go:reconnect-close:{session}")
        {
            Console.Error.WriteLine($"Reconnect disconnect mismatch session={session} received={(session < received.Length && received[session])} data={text}");
            failed = true;
            return;
        }
        nextSession++;
    };

    if (!server.Start(port))
    {
        Console.Error.WriteLine("failed to start reconnect server");
        Environment.Exit(2);
    }

    Console.WriteLine($"READY 127.0.0.1:{port}");
    var deadline = DateTime.UtcNow.AddSeconds(20);
    while (DateTime.UtcNow < deadline && nextSession < received.Length && !failed)
    {
        server.PollEvents();
        Thread.Sleep(15);
    }

    server.Stop();
    if (failed || nextSession != received.Length)
    {
        Console.Error.WriteLine($"reconnect completed {nextSession}/{received.Length}");
        Environment.Exit(3);
    }
    Console.WriteLine("DONE");
}

sealed class DropReliableInboundLayer : PacketLayerBase
{
    private const byte PropertyChanneled = 1;
    private const byte PropertyReliableMerged = 2;
    private readonly string _name;
    private readonly byte _method;
    private int _remaining;

    public DropReliableInboundLayer(string name, byte method, int count) : base(0)
    {
        _name = name;
        _method = method;
        _remaining = count;
    }

    public override void ProcessInboundPacket(ref IPEndPoint endPoint, ref byte[] data, ref int length)
    {
        if (_remaining <= 0 || length < 4)
            return;

        var property = (byte)(data[0] & 0x1f);
        if (property != PropertyChanneled && property != PropertyReliableMerged)
            return;

        var method = (byte)(data[3] % 4);
        if (method != _method)
            return;

        _remaining--;
        Console.WriteLine($"DROP {_name}-inbound remaining={_remaining}");
        length = 0;
    }

    public override void ProcessOutBoundPacket(ref IPEndPoint endPoint, ref byte[] data, ref int offset, ref int length)
    {
    }
}

sealed class DropEveryReliableInboundLayer : PacketLayerBase
{
    private const byte PropertyChanneled = 1;
    private const byte PropertyReliableMerged = 2;
    private readonly string _name;
    private readonly byte _method;
    private readonly int _every;
    private readonly int _limit;
    private int _seen;

    public DropEveryReliableInboundLayer(string name, byte method, int every, int limit) : base(0)
    {
        if (every <= 0)
            throw new ArgumentOutOfRangeException(nameof(every));
        if (limit < 0)
            throw new ArgumentOutOfRangeException(nameof(limit));
        _name = name;
        _method = method;
        _every = every;
        _limit = limit;
    }

    public override void ProcessInboundPacket(ref IPEndPoint endPoint, ref byte[] data, ref int length)
    {
        if (_seen >= _limit || length < 4)
            return;

        var property = (byte)(data[0] & 0x1f);
        if (property != PropertyChanneled && property != PropertyReliableMerged)
            return;

        var method = (byte)(data[3] % 4);
        if (method != _method)
            return;

        _seen++;
        if (_seen % _every != 0)
            return;

        Console.WriteLine($"DROP {_name}-inbound every={_every} seen={_seen}/{_limit}");
        length = 0;
    }

    public override void ProcessOutBoundPacket(ref IPEndPoint endPoint, ref byte[] data, ref int offset, ref int length)
    {
    }
}
