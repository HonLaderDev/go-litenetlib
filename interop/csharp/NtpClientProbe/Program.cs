using LiteNetLib;
using LiteNetLib.Utils;
using System.Net;

var host = args.Length > 0 ? args[0] : "127.0.0.1";
var port = args.Length > 1 ? int.Parse(args[1]) : 9123;

var listener = new EventBasedNetListener();
var manager = new NetManager(listener);
var received = false;
var failed = false;

listener.NtpResponseEvent += packet =>
{
    received = true;
    try
    {
        Console.WriteLine($"NTP mode={(int)packet.Mode} version={packet.VersionNumber} stratum={packet.Stratum} rtt_ms={packet.RoundTripTime.TotalMilliseconds:F3} offset_ms={packet.CorrectionOffset.TotalMilliseconds:F3}");
        if (packet.Mode != NtpMode.Server || packet.VersionNumber != 4 || packet.Stratum != 1)
        {
            Console.Error.WriteLine("unexpected NTP packet metadata");
            failed = true;
        }
    }
    catch (Exception ex)
    {
        Console.Error.WriteLine($"invalid NTP reply: {ex.Message}");
        failed = true;
    }
};

if (!manager.Start())
{
    Console.Error.WriteLine("failed to start NTP client");
    Environment.Exit(2);
}

manager.CreateNtpRequest(new IPEndPoint(IPAddress.Parse(host), port));
var deadline = DateTime.UtcNow.AddSeconds(5);
while (DateTime.UtcNow < deadline && !received && !failed)
{
    manager.PollEvents();
    Thread.Sleep(15);
}

manager.Stop();

if (!received)
{
    Console.Error.WriteLine("NTP response timed out");
    Environment.Exit(3);
}
if (failed)
{
    Environment.Exit(4);
}
Console.WriteLine("DONE");
