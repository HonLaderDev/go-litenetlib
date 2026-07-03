using LiteNetLib;
using System.Net;

var host = args.Length > 0 ? args[0] : "127.0.0.1";
var port = args.Length > 1 ? int.Parse(args[1]) : 9124;
var token = args.Length > 2 ? args[2] : "nat-interop";
var mediator = new IPEndPoint(IPAddress.Parse(host), port);

var peerA = new NatPeer("A", mediator, token);
var peerB = new NatPeer("B", mediator, token);

peerA.Start();
peerB.Start();
peerA.SendRequest();
peerB.SendRequest();

var deadline = DateTime.UtcNow.AddSeconds(8);
while (DateTime.UtcNow < deadline && (!peerA.ExternalSuccess || !peerB.ExternalSuccess) && !peerA.Failed && !peerB.Failed)
{
    peerA.Poll();
    peerB.Poll();
    Thread.Sleep(15);
}

peerA.Stop();
peerB.Stop();

if (peerA.Failed || peerB.Failed || !peerA.ExternalSuccess || !peerB.ExternalSuccess)
{
    Console.Error.WriteLine($"NAT probe failed A={peerA.ExternalSuccess} B={peerB.ExternalSuccess}");
    Environment.Exit(3);
}

Console.WriteLine("DONE");

sealed class NatPeer
{
    private readonly string _name;
    private readonly IPEndPoint _mediator;
    private readonly string _token;
    private readonly EventBasedNetListener _netListener = new();
    private readonly EventBasedNatPunchListener _natListener = new();
    private readonly NetManager _manager;

    public bool ExternalSuccess { get; private set; }
    public bool Failed { get; private set; }

    public NatPeer(string name, IPEndPoint mediator, string token)
    {
        _name = name;
        _mediator = mediator;
        _token = token;
        _manager = new NetManager(_netListener)
        {
            NatPunchEnabled = true,
            UnconnectedMessagesEnabled = true,
        };
        _natListener.NatIntroductionSuccess += (target, type, successToken) =>
        {
            Console.WriteLine($"{_name} SUCCESS type={type} target={target} token={successToken}");
            if (successToken != _token)
            {
                Failed = true;
                return;
            }
            if (type == NatAddressType.External)
                ExternalSuccess = true;
        };
    }

    public void Start()
    {
        if (!_manager.Start())
        {
            Console.Error.WriteLine($"{_name} failed to start");
            Failed = true;
            return;
        }
        _manager.NatPunchModule.Init(_natListener);
        Console.WriteLine($"{_name} LOCAL port={_manager.LocalPort}");
    }

    public void SendRequest()
    {
        _manager.NatPunchModule.SendNatIntroduceRequest(_mediator, _token);
    }

    public void Poll()
    {
        _manager.PollEvents();
        _manager.NatPunchModule.PollEvents();
    }

    public void Stop()
    {
        _manager.Stop();
    }
}
