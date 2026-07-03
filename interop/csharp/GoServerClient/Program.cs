using LiteNetLib;
using LiteNetLib.Layers;
using LiteNetLib.Utils;
using System.Net;
using System.Net.Sockets;

static string Repeat(char ch, int count) => new(ch, count);

var scenarios = new[]
{
    new { Name = "reliable-ordered", Method = DeliveryMethod.ReliableOrdered, Channel = (byte)0, Text = "csharp:reliable-ordered", Reply = "go:reliable-ordered" },
    new { Name = "reliable-unordered", Method = DeliveryMethod.ReliableUnordered, Channel = (byte)1, Text = "csharp:reliable-unordered", Reply = "go:reliable-unordered" },
    new { Name = "sequenced", Method = DeliveryMethod.Sequenced, Channel = (byte)2, Text = "csharp:sequenced", Reply = "go:sequenced" },
    new { Name = "reliable-sequenced", Method = DeliveryMethod.ReliableSequenced, Channel = (byte)3, Text = "csharp:reliable-sequenced", Reply = "go:reliable-sequenced" },
    new { Name = "unreliable", Method = DeliveryMethod.Unreliable, Channel = (byte)0, Text = "csharp:unreliable", Reply = "go:unreliable" },
    new { Name = "fragmented", Method = DeliveryMethod.ReliableOrdered, Channel = (byte)0, Text = "csharp:" + Repeat('x', 2864), Reply = "go:fragmented" },
};

var host = args.Length > 0 ? args[0] : "127.0.0.1";
var port = args.Length > 1 ? int.Parse(args[1]) : 9050;
var key = args.Length > 2 ? args[2] : "test_server";
var layerName = args.Length > 3 ? args[3] : "none";
var mode = args.Length > 4 ? args[4] : "normal";
var pacedBurst = layerName.StartsWith("drop-every-", StringComparison.Ordinal);
const int BurstCount = 64 + 16;

if (mode.StartsWith("reconnect", StringComparison.Ordinal))
{
    RunReconnectClient(host, port, key, layerName, mode);
    return;
}

var listener = new EventBasedNetListener();
var client = new NetManager(listener, MakeLayer(layerName));
client.ChannelsCount = 4;
var connected = false;
var failed = false;
var sendIndex = 0;
var receiveIndex = 0;
var burstSendIndex = 0;
var burstReceiveIndex = 0;
var unorderedBurstSendIndex = 0;
var unorderedBurstReceiveIndex = 0;
var reliableSequencedBurstSent = false;
var reliableSequencedBurstSeen = false;
var disconnectSeen = false;
var deliveryReceiveSeen = false;
var deliveryEventSeen = false;
var burstSentLogged = false;
var unorderedBurstSentLogged = false;
var traceLayer = Environment.GetEnvironmentVariable("TRACE_LAYER") == "1";
var unorderedBurstSeen = new bool[BurstCount];
NetPeer? activePeer = null;

void SendNext(NetPeer peer)
{
    if (sendIndex >= scenarios.Length)
        return;
    var scenario = scenarios[sendIndex++];
    var writer = new NetDataWriter();
    writer.Put(scenario.Text);
    peer.Send(writer, scenario.Channel, scenario.Method);
}

void SendBurst(NetPeer peer)
{
    if (pacedBurst && burstSendIndex > burstReceiveIndex)
        return;
    while (burstSendIndex < BurstCount && peer.GetPacketsCountInReliableQueue(0, true) < 8)
    {
        var writer = new NetDataWriter();
        writer.Put($"csharp:burst:{burstSendIndex:00}");
        if (traceLayer)
            Console.WriteLine($"TRACE send-burst index={burstSendIndex} received={burstReceiveIndex} queue={peer.GetPacketsCountInReliableQueue(0, true)}");
        peer.Send(writer, (byte)0, DeliveryMethod.ReliableOrdered);
		burstSendIndex++;
        if (pacedBurst)
            break;
	}
    if (burstSendIndex == BurstCount && !burstSentLogged)
    {
        burstSentLogged = true;
        Console.WriteLine($"BURST sent={burstSendIndex}");
    }
}

void SendUnorderedBurst(NetPeer peer)
{
    if (pacedBurst && unorderedBurstSendIndex > unorderedBurstReceiveIndex)
        return;
    while (unorderedBurstSendIndex < BurstCount && peer.GetPacketsCountInReliableQueue(1, true) < 8)
    {
        var writer = new NetDataWriter();
        writer.Put($"csharp:unordered-burst:{unorderedBurstSendIndex:00}");
        peer.Send(writer, (byte)1, DeliveryMethod.ReliableUnordered);
        unorderedBurstSendIndex++;
        if (pacedBurst)
            break;
    }
    if (unorderedBurstSendIndex == BurstCount && !unorderedBurstSentLogged)
    {
        unorderedBurstSentLogged = true;
        Console.WriteLine($"UNORDERED_BURST sent={unorderedBurstSendIndex}");
    }
}

void SendReliableSequencedBurst(NetPeer peer)
{
    if (reliableSequencedBurstSent)
        return;
    for (var i = 0; i < BurstCount; i++)
    {
        var writer = new NetDataWriter();
        writer.Put($"csharp:reliable-sequenced-burst:{i:00}");
        peer.Send(writer, (byte)3, DeliveryMethod.ReliableSequenced);
    }
    reliableSequencedBurstSent = true;
    Console.WriteLine($"RELIABLE_SEQUENCED_BURST sent={BurstCount}");
}

listener.PeerConnectedEvent += peer =>
{
    connected = true;
    activePeer = peer;
    SendNext(peer);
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
        burstReceiveIndex++;
        reader.Recycle();
        if (burstReceiveIndex == BurstCount)
            SendUnorderedBurst(peer);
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
        reader.Recycle();
        if (unorderedBurstReceiveIndex == BurstCount)
            SendReliableSequencedBurst(peer);
        else
            SendUnorderedBurst(peer);
        return;
    }

    if (receiveIndex == scenarios.Length && burstReceiveIndex == BurstCount && unorderedBurstReceiveIndex == BurstCount && !reliableSequencedBurstSeen)
    {
        var burstText = reader.GetString();
        Console.WriteLine($"RECV scenario=reliable-sequenced-burst method={(byte)method} channel={channel} len={burstText.Length}");
        var expected = $"go:reliable-sequenced-burst:{BurstCount - 1:00}";
        if (method != DeliveryMethod.ReliableSequenced || channel != 3 || burstText != expected)
        {
            Console.Error.WriteLine($"Reliable sequenced burst mismatch method={(byte)method} channel={channel} data={burstText}");
            failed = true;
            reader.Recycle();
            return;
        }
        reliableSequencedBurstSeen = true;
        reader.Recycle();
        return;
    }

    if (receiveIndex == scenarios.Length)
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

        var writer = new NetDataWriter();
        writer.Put("csharp:delivery-event");
        peer.SendWithDeliveryEvent(writer, (byte)0, DeliveryMethod.ReliableOrdered, "csharp-client-delivery-id");
        return;
    }

    var scenario = scenarios[receiveIndex++];
    var text = reader.GetString();
    Console.WriteLine($"RECV scenario={scenario.Name} method={(byte)method} channel={channel} len={text.Length}");
    if (method != scenario.Method || channel != scenario.Channel || text != scenario.Reply)
    {
        Console.Error.WriteLine($"Mismatch scenario={scenario.Name} method={(byte)method} channel={channel} data={text}");
        failed = true;
    }
    reader.Recycle();
    if (receiveIndex == scenarios.Length)
        SendBurst(peer);
    else
        SendNext(peer);
};

listener.DeliveryEvent += (peer, userData) =>
{
    Console.WriteLine($"DELIVERED userData={userData}");
    if ((string)userData != "csharp-client-delivery-id")
    {
        Console.Error.WriteLine($"Delivery event mismatch userData={userData}");
        failed = true;
        return;
    }
    deliveryEventSeen = true;
};

listener.PeerDisconnectedEvent += (peer, info) =>
{
    if (receiveIndex < scenarios.Length || !deliveryReceiveSeen || !deliveryEventSeen)
    {
        Console.Error.WriteLine($"DISCONNECT reason={info.Reason} deliveryReceive={deliveryReceiveSeen} deliveryEvent={deliveryEventSeen}");
        failed = true;
        return;
    }
    var text = info.AdditionalData.GetString();
    Console.WriteLine($"DISCONNECT reason={info.Reason} len={text.Length}");
    if (info.Reason != DisconnectReason.RemoteConnectionClose || text != "go:disconnect")
    {
        Console.Error.WriteLine($"Disconnect mismatch reason={info.Reason} data={text}");
        failed = true;
    }
    disconnectSeen = true;
};

if (!client.Start())
{
    Console.Error.WriteLine("failed to start client");
    Environment.Exit(2);
}

if (!ProbeUnconnected(host, port, layerName))
{
    Environment.Exit(5);
}

client.Connect(host, port, key);
var deadline = DateTime.UtcNow.AddSeconds(30);
while (DateTime.UtcNow < deadline && (!disconnectSeen || receiveIndex < scenarios.Length || burstReceiveIndex < BurstCount || unorderedBurstReceiveIndex < BurstCount || !reliableSequencedBurstSeen || !deliveryReceiveSeen || !deliveryEventSeen) && !failed)
{
    client.PollEvents();
    if (activePeer != null && receiveIndex == scenarios.Length && burstSendIndex < BurstCount)
        SendBurst(activePeer);
    if (activePeer != null && receiveIndex == scenarios.Length && burstReceiveIndex == BurstCount && unorderedBurstSendIndex < BurstCount)
        SendUnorderedBurst(activePeer);
    if (activePeer != null && receiveIndex == scenarios.Length && burstReceiveIndex == BurstCount && unorderedBurstReceiveIndex == BurstCount)
        SendReliableSequencedBurst(activePeer);
    Thread.Sleep(15);
}

client.Stop();

if (!connected)
{
    Console.Error.WriteLine("client did not connect");
    Environment.Exit(3);
}
if (failed || receiveIndex != scenarios.Length || burstReceiveIndex != BurstCount || unorderedBurstReceiveIndex != BurstCount || !reliableSequencedBurstSeen || !deliveryReceiveSeen || !deliveryEventSeen || !disconnectSeen)
{
    Console.Error.WriteLine($"client completed {receiveIndex}/{scenarios.Length} scenarios burst={burstReceiveIndex}/{BurstCount} unorderedBurst={unorderedBurstReceiveIndex}/{BurstCount} reliableSequencedBurst={reliableSequencedBurstSeen} deliveryReceive={deliveryReceiveSeen} deliveryEvent={deliveryEventSeen} disconnect={disconnectSeen}");
    Environment.Exit(4);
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
    if (name.StartsWith("drop-every-reliable-ordered-outbound:", StringComparison.Ordinal))
    {
        var parts = name["drop-every-reliable-ordered-outbound:".Length..].Split(':');
        if (parts.Length != 2)
            throw new ArgumentException($"invalid packet layer {name}");
        return new DropEveryReliableOutboundLayer("reliable-ordered", 2, int.Parse(parts[0]), int.Parse(parts[1]));
    }
    if (name.StartsWith("drop-every-reliable-unordered-outbound:", StringComparison.Ordinal))
    {
        var parts = name["drop-every-reliable-unordered-outbound:".Length..].Split(':');
        if (parts.Length != 2)
            throw new ArgumentException($"invalid packet layer {name}");
        return new DropEveryReliableOutboundLayer("reliable-unordered", 0, int.Parse(parts[0]), int.Parse(parts[1]));
    }
    if (name.StartsWith("drop-every-reliable-sequenced-outbound:", StringComparison.Ordinal))
    {
        var parts = name["drop-every-reliable-sequenced-outbound:".Length..].Split(':');
        if (parts.Length != 2)
            throw new ArgumentException($"invalid packet layer {name}");
        return new DropEveryReliableOutboundLayer("reliable-sequenced", 3, int.Parse(parts[0]), int.Parse(parts[1]));
    }
    throw new ArgumentException($"unknown packet layer {name}");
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

static void RunReconnectClient(string host, int port, string key, string layerName, string mode)
{
	var delivery = ReconnectDelivery(mode);
	var failed = false;

	for (var session = 0; session < 2 && !failed; session++)
	{
		var currentSession = session;
		var connected = false;
		var received = false;
		var disconnected = false;
		var listener = new EventBasedNetListener();
		var client = new NetManager(listener, MakeLayer(layerName));
		client.ChannelsCount = 4;

		listener.PeerConnectedEvent += peer =>
		{
			connected = true;
			var writer = new NetDataWriter();
			writer.Put($"csharp:reconnect:{currentSession}");
			peer.Send(writer, delivery.Channel, delivery.Method);
		};

		listener.NetworkReceiveEvent += (peer, reader, channel, method) =>
		{
			var text = reader.GetString();
			Console.WriteLine($"RECONNECT_RECV session={currentSession} method={(byte)method} channel={channel} data={text}");
			if (method != delivery.Method || channel != delivery.Channel || text != $"go:reconnect:{currentSession}")
			{
				Console.Error.WriteLine($"Reconnect receive mismatch session={currentSession} method={(byte)method} channel={channel} data={text}");
				failed = true;
				reader.Recycle();
				return;
			}
			received = true;
			reader.Recycle();
			var writer = new NetDataWriter();
			writer.Put($"csharp:reconnect-close:{currentSession}");
			peer.Disconnect(writer);
		};

		listener.PeerDisconnectedEvent += (peer, info) =>
		{
			Console.WriteLine($"RECONNECT_DISCONNECT session={currentSession} reason={info.Reason}");
			disconnected = true;
		};

		if (!client.Start())
		{
			Console.Error.WriteLine("failed to start reconnect client");
			Environment.Exit(2);
		}
		client.Connect(host, port, key);
		var deadline = DateTime.UtcNow.AddSeconds(15);
		while (DateTime.UtcNow < deadline && !disconnected && !failed)
        {
            client.PollEvents();
            Thread.Sleep(15);
        }
        if (!connected || !received || !disconnected)
        {
			Console.Error.WriteLine($"reconnect session {session} incomplete connected={connected} received={received} disconnected={disconnected}");
			failed = true;
		}
		client.Stop();
		Thread.Sleep(200);
	}

	if (failed)
		Environment.Exit(3);
	Console.WriteLine("DONE");
}

static bool ProbeUnconnected(string host, int port, string layerName)
{
    using var udp = new UdpClient(AddressFamily.InterNetwork);
    udp.Client.ReceiveTimeout = 5000;
    var endpoint = new IPEndPoint(IPAddress.Parse(host), port);
    var layer = MakeLayer(layerName);

    if (!ProbeRawPacket(udp, layer, endpoint, 9, "csharp:unconnected", "go:unconnected", "UNCONNECTED"))
        return false;
    return ProbeRawPacket(udp, layer, endpoint, 12, "csharp:broadcast", "go:broadcast", "BROADCAST");
}

static bool ProbeRawPacket(UdpClient udp, PacketLayerBase? layer, IPEndPoint endpoint, byte property, string request, string expectedReply, string label)
{
    var writer = new NetDataWriter();
    writer.Put(request);
    var data = new byte[writer.Length + 16];
    data[0] = property;
    Buffer.BlockCopy(writer.Data, 0, data, 1, writer.Length);

    var sendEndpoint = endpoint;
    var offset = 0;
    var length = writer.Length + 1;
    layer?.ProcessOutBoundPacket(ref sendEndpoint, ref data, ref offset, ref length);
    udp.Send(data, length, endpoint);

    IPEndPoint remote = new(IPAddress.Any, 0);
    byte[] response;
    try
    {
        response = udp.Receive(ref remote);
    }
    catch (SocketException)
    {
        Console.Error.WriteLine($"{label.ToLowerInvariant()} response not received");
        return false;
    }

    var responseLength = response.Length;
    layer?.ProcessInboundPacket(ref remote, ref response, ref responseLength);
    if (responseLength <= 1 || (response[0] & 0x1f) != 9)
    {
        Console.Error.WriteLine($"invalid {label.ToLowerInvariant()} response");
        return false;
    }

    var reader = new NetDataReader(response, 1, responseLength);
    var text = reader.GetString();
    Console.WriteLine($"{label} len={text.Length}");
    if (text != expectedReply)
    {
        Console.Error.WriteLine($"{label} mismatch data={text}");
        return false;
    }
    return true;
}

sealed class DropEveryReliableOutboundLayer : PacketLayerBase
{
    private const byte PropertyChanneled = 1;
    private const byte PropertyReliableMerged = 2;
    private readonly string _name;
    private readonly byte _method;
    private readonly int _every;
    private readonly int _limit;
    private readonly bool _trace = Environment.GetEnvironmentVariable("TRACE_LAYER") == "1";
    private int _seen;

    public DropEveryReliableOutboundLayer(string name, byte method, int every, int limit) : base(0)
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
    }

    public override void ProcessOutBoundPacket(ref IPEndPoint endPoint, ref byte[] data, ref int offset, ref int length)
    {
        if (_seen >= _limit || length < 4)
            return;

        var property = (byte)(data[offset] & 0x1f);
        if (property != PropertyChanneled && property != PropertyReliableMerged)
            return;

        var method = (byte)(data[offset + 3] % 4);
        if (method != _method)
            return;

        _seen++;
        if (_trace)
        {
            var sequence = length >= 4 ? BitConverter.ToUInt16(data, offset + 1) : 0;
            Console.WriteLine($"TRACE {_name}-outbound seq={sequence} seen={_seen}/{_limit}");
        }
        if (_seen % _every != 0)
            return;

        Console.WriteLine($"DROP {_name}-outbound every={_every} seen={_seen}/{_limit}");
        length = 0;
    }
}
