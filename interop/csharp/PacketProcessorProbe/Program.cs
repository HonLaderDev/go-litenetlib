using LiteNetLib.Utils;
using System.Reflection;
using System.Net;
using System.Runtime.Serialization;

var writer = new NetDataWriter();
var processor = new NetPacketProcessor();
var packet = new InteropPacket
{
    ID = 42,
    Name = "hello"
};
processor.WriteNetSerializable(writer, ref packet);
Console.WriteLine("serializable=" + Convert.ToHexString(writer.Data.AsSpan(0, writer.Length)));

writer.Reset();
var reflected = new ReflectedPacket
{
    ID = 42,
    Name = "hello",
    Score = 7,
    Data = new byte[] { 1, 2, 3 },
    Values = new int[] { 4, 5 },
};
processor.Write(writer, reflected);
Console.WriteLine("reflected=" + Convert.ToHexString(writer.Data.AsSpan(0, writer.Length)));

writer.Reset();
var extended = new ExtendedPacket
{
    ID = Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"),
    Address = new IPEndPoint(IPAddress.Parse("127.0.0.1"), 19132),
    ByteMode = ByteMode.Beta,
    IntMode = IntMode.Gamma,
};
processor.Write(writer, extended);
Console.WriteLine("extended=" + Convert.ToHexString(writer.Data.AsSpan(0, writer.Length)));

writer.Reset();
serializerArrayProbe(writer);

static void serializerArrayProbe(NetDataWriter writer)
{
    var serializer = new NetSerializer();
    serializer.Serialize(writer, new SpecialArrayPacket
    {
        IDs = new[]
        {
            Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"),
            Guid.Parse("10213243-5465-7687-98a9-bacbdcedfe0f"),
        },
        Addresses = new[]
        {
            new IPEndPoint(IPAddress.Parse("127.0.0.1"), 19132),
            new IPEndPoint(IPAddress.Parse("2001:db8::1"), 19133),
        },
    });
Console.WriteLine("special-arrays=" + Convert.ToHexString(writer.Data.AsSpan(0, writer.Length)));
}

writer.Reset();
writer.PutBytesWithLength(new byte[] { 1, 2, 3 });
writer.PutBytesWithLength(Array.Empty<byte>());
Console.WriteLine("data-bytes-with-length=" + Convert.ToHexString(writer.Data.AsSpan(0, writer.Length)));
writer.Reset();
writer.PutSBytesWithLength(new sbyte[] { -1, 0, 2 });
writer.PutSBytesWithLength(Array.Empty<sbyte>());
Console.WriteLine("data-sbytes-with-length=" + Convert.ToHexString(writer.Data.AsSpan(0, writer.Length)));
writer.Reset();
writer.Put(new byte[] { 9, 8, 7, 6 });
var remainingReader = new NetDataReader(writer.Data, 0, writer.Length);
_ = remainingReader.GetByte();
var remainingPeek = remainingReader.PeekRemainingBytes();
var remainingPeekPosition = remainingReader.Position;
var remainingRead = remainingReader.GetRemainingBytes();
Console.WriteLine($"data-remaining=peek={Convert.ToHexString(remainingPeek)};peek-pos={remainingPeekPosition};read={Convert.ToHexString(remainingRead)};read-pos={remainingReader.Position}");
writer.Reset();
writer.Put((sbyte)-2);
writer.PutBytesWithLength(new byte[] { 5, 6 });
var tryReader = new NetDataReader(writer.Data, 0, writer.Length);
var peekSByte = tryReader.PeekSByte();
var peekSBytePosition = tryReader.Position;
var readSByte = tryReader.GetSByte();
var tryOk = tryReader.TryGetBytesWithLength(out var tryBytes);
var truncatedReader = new NetDataReader(new byte[] { 3, 0, 1 }, 0, 3);
var tryTruncatedOk = truncatedReader.TryGetBytesWithLength(out var tryTruncatedBytes);
Console.WriteLine($"data-peek-try=sbyte-peek={peekSByte};peek-pos={peekSBytePosition};sbyte-read={readSByte};try-ok={tryOk};try={Convert.ToHexString(tryBytes ?? Array.Empty<byte>())};truncated-ok={tryTruncatedOk};truncated-null={tryTruncatedBytes is null};truncated-pos={truncatedReader.Position}");
PrintUnsupported("data-string-too-long", () => writer.Put(new string('a', ushort.MaxValue)));
writer.Reset();
writer.Put("abcdef", 3);
writer.Put("xy", 10);
writer.Put("abcdef", 0);
Console.WriteLine("data-string-max-write=" + Convert.ToHexString(writer.Data.AsSpan(0, writer.Length)));
writer.Reset();
try
{
    writer.Put("ab😀c", 3);
    Console.WriteLine($"data-string-max-surrogate-write=OK;len={writer.Length}");
}
catch (Exception ex)
{
    Console.WriteLine($"data-string-max-surrogate-write={ex.GetType().Name}:{ex.Message};len={writer.Length}");
}
writer.Reset();
writer.Put((ushort)2);
writer.Put((byte)0xFF);
PrintUnsupported("data-invalid-string-read", () => _ = new NetDataReader(writer.Data, 0, writer.Length).GetString());
writer.Reset();
writer.PutLargeString("hello");
writer.PutLargeString("");
var largeStringBytes = Convert.ToHexString(writer.Data.AsSpan(0, writer.Length));
var largeStringReader = new NetDataReader(writer.Data, 0, writer.Length);
var largeStringFirst = largeStringReader.GetLargeString();
var largeStringSecond = largeStringReader.GetLargeString();
var negativeLargeString = new NetDataReader(new byte[] { 0xFF, 0xFF, 0xFF, 0xFF }, 0, 4).GetLargeString();
Console.WriteLine($"data-large-string={largeStringBytes};first={largeStringFirst};second={FormatString(largeStringSecond)};negative={FormatString(negativeLargeString)}");
PrintUnsupported("data-invalid-large-string-read", () => _ = new NetDataReader(new byte[] { 1, 0, 0, 0, 0xFF }, 0, 5).GetLargeString());
writer.Reset();
writer.Put("abcd");
writer.Put("xy");
var stringLimitReader = new NetDataReader(writer.Data, 0, writer.Length);
var stringLimitPeekLimited = stringLimitReader.PeekString(3);
var stringLimitPeekPosition = stringLimitReader.Position;
var stringLimitPeek = stringLimitReader.PeekString();
var stringLimitRead = stringLimitReader.GetString(3);
var stringLimitReadPosition = stringLimitReader.Position;
var stringLimitTryOk = stringLimitReader.TryGetString(out var stringLimitTryValue);
Console.WriteLine($"data-string-max-peek-try=peek-limited={FormatString(stringLimitPeekLimited)};peek-pos={stringLimitPeekPosition};peek={stringLimitPeek};read-limited={FormatString(stringLimitRead)};read-pos={stringLimitReadPosition};try-ok={stringLimitTryOk};try={stringLimitTryValue}");
writer.Reset();
writer.Put("a😀");
var utf16LimitedReader = new NetDataReader(writer.Data, 0, writer.Length);
Console.WriteLine($"data-string-max-utf16={FormatString(utf16LimitedReader.GetString(2))};pos={utf16LimitedReader.Position}");
var invalidTryReader = new NetDataReader(new byte[] { 2, 0, 0xFF }, 0, 3);
try
{
    var invalidTryOk = invalidTryReader.TryGetString(out var invalidTryValue);
    Console.WriteLine($"data-invalid-string-try=ok={invalidTryOk};value={FormatString(invalidTryValue ?? "")};pos={invalidTryReader.Position}");
}
catch (Exception ex)
{
    Console.WriteLine($"data-invalid-string-try={ex.GetType().Name}:{ex.Message};pos={invalidTryReader.Position}");
}

writer.Reset();
processor.RegisterNestedType<CustomNestedValue>(
    (w, value) =>
    {
        w.Put(value.X);
        w.Put(value.Label);
    },
    r => new CustomNestedValue(r.GetInt(), r.GetString()));
var nested = new CustomNestedPacket
{
    ID = 7,
    Nested = new CustomNestedValue(11, "one"),
    Items = new[]
    {
        new CustomNestedValue(22, "two"),
        new CustomNestedValue(33, "three"),
    },
};
processor.Write(writer, nested);
Console.WriteLine("custom-nested=" + Convert.ToHexString(writer.Data.AsSpan(0, writer.Length)));

writer.Reset();
var serializer = new NetSerializer();
serializer.RegisterNestedType<CustomNestedValue>(
    (w, value) =>
    {
        w.Put(value.X);
        w.Put(value.Label);
    },
    r => new CustomNestedValue(r.GetInt(), r.GetString()));
var listPacket = new ListMutationPacket
{
    ID = 9,
    Values = new List<CustomNestedValue>
    {
        new(7, "seven"),
        new(8, "eight"),
    },
};
serializer.Serialize(writer, listPacket);
var listBytes = Convert.ToHexString(writer.Data.AsSpan(0, writer.Length));
var targetList = new List<CustomNestedValue>
{
    new(100, "old-a"),
    new(101, "old-b"),
    new(102, "old-c"),
    new(103, "old-d"),
};
var target = new ListMutationPacket
{
    ID = 1,
    Values = targetList,
};
var ok = serializer.Deserialize(new NetDataReader(writer.Data, 0, writer.Length), target);
Console.WriteLine($"list-mutation={listBytes};ok={ok};same-list={ReferenceEquals(target.Values, targetList)};id={target.ID};values={string.Join(",", target.Values.Select(v => $"{v.X}:{v.Label}"))}");

writer.Reset();
serializer.Serialize(writer, new ListMutationPacket
{
    ID = 10,
    Values = null!,
});
var nullListBytes = Convert.ToHexString(writer.Data.AsSpan(0, writer.Length));
var nullListTarget = new ListMutationPacket
{
    ID = 1,
    Values = null!,
};
var nullListOk = serializer.Deserialize(new NetDataReader(writer.Data, 0, writer.Length), nullListTarget);
Console.WriteLine($"custom-list-null={nullListBytes};ok={nullListOk};list-null={nullListTarget.Values is null};id={nullListTarget.ID};count={nullListTarget.Values?.Count ?? -1}");

writer.Reset();
var nestedSerializableSerializer = new NetSerializer();
nestedSerializableSerializer.RegisterNestedType(() => new NestedSerializableClass());
nestedSerializableSerializer.Serialize(writer, new NestedSerializablePacket
{
    ID = 12,
    Value = new NestedSerializableClass(13, "thirteen"),
    Items = new[]
    {
        new NestedSerializableClass(14, "fourteen"),
        new NestedSerializableClass(15, "fifteen"),
    },
});
Console.WriteLine("nested-netserializable-class=" + Convert.ToHexString(writer.Data.AsSpan(0, writer.Length)));

PrintUnsupported("unsupported-list-int", () => serializer.Serialize(writer, new UnsupportedListPacket { Values = new List<int> { 1, 2 } }));
PrintUnsupported("unsupported-enum-long", () => serializer.Serialize(writer, new UnsupportedEnumPacket { Mode = LongMode.Value }));
PrintUnsupported("unsupported-enum-array", () => serializer.Serialize(writer, new UnsupportedEnumArrayPacket { Modes = new[] { ByteMode.Alpha, ByteMode.Beta } }));
PrintUnsupported("unsupported-enum-list", () => serializer.Serialize(writer, new UnsupportedEnumListPacket { Modes = new List<ByteMode> { ByteMode.Alpha, ByteMode.Beta } }));
PrintUnsupported("unsupported-dictionary", () => serializer.Serialize(writer, new UnsupportedDictionaryPacket { Values = new Dictionary<string, int> { ["one"] = 1 } }));

writer.Reset();
serializer.Serialize(writer, new IgnoredMetadataPacket { ID = 17, Ignored = 99, Name = "kept" });
Console.WriteLine("ignored-metadata=" + Convert.ToHexString(writer.Data.AsSpan(0, writer.Length)));

writer.Reset();
serializer.Serialize(writer, new PropertyOrderingPacket { Zeta = 31, Alpha = "first", Middle = 9 });
Console.WriteLine("property-ordering=" + Convert.ToHexString(writer.Data.AsSpan(0, writer.Length)));

writer.Reset();
serializer.Serialize(writer, new DataMemberMetadataPacket { Later = 23, Earlier = "meta", Tail = 4 });
Console.WriteLine("data-member-metadata=" + Convert.ToHexString(writer.Data.AsSpan(0, writer.Length)));

writer.Reset();
serializer.Serialize(writer, new AccessorMetadataPacket { Public = 12, Name = "visible" });
Console.WriteLine("accessor-metadata=" + Convert.ToHexString(writer.Data.AsSpan(0, writer.Length)));

writer.Reset();
serializer.Serialize(writer, new PrimitiveParityPacket
{
    Flag = true,
    SByte = -2,
    Byte = 250,
    Short = -1234,
    UShort = 60000,
    Int = -123456789,
    UInt = 4000000000,
    Long = -1234567890123456789,
    ULong = 12345678901234567890,
    Float = 1.5f,
    Double = -2.25,
    Char = 'Ж',
    Flags = new[] { true, false, true },
    SBytes = new sbyte[] { -1, 2 },
    Bytes = new byte[] { 3, 4 },
    Shorts = new short[] { -5, 6 },
    UShorts = new ushort[] { 7, 60000 },
    Ints = new[] { -8, 9 },
    UInts = new uint[] { 10, 4000000000 },
    Longs = new long[] { -11, 12 },
    ULongs = new ulong[] { 13, 12345678901234567890 },
    Floats = new[] { 1.25f, -3.5f },
    Doubles = new[] { 2.5, -4.75 },
    Chars = new[] { 'A', 'Ж' },
});
Console.WriteLine("primitive-parity=" + Convert.ToHexString(writer.Data.AsSpan(0, writer.Length)));

writer.Reset();
var limitedSerializer = new NetSerializer(3);
limitedSerializer.Serialize(writer, new StringLimitPacket { Name = "abcdef" });
var limitedBytes = Convert.ToHexString(writer.Data.AsSpan(0, writer.Length));
writer.Reset();
writer.Put("abcdef");
var limitedTarget = new StringLimitPacket();
var limitedOk = limitedSerializer.Deserialize(new NetDataReader(writer.Data, 0, writer.Length), limitedTarget);
Console.WriteLine($"string-limit={limitedBytes};ok={limitedOk};overlong={limitedTarget.Name}");

PrintUnsupported("string-limit-surrogate-write", () => limitedSerializer.Serialize(writer, new StringLimitPacket { Name = "ab😀c" }));
writer.Reset();
writer.Put("ab😀");
var surrogateLimitedTarget = new StringLimitPacket();
var surrogateLimitedOk = limitedSerializer.Deserialize(new NetDataReader(writer.Data, 0, writer.Length), surrogateLimitedTarget);
Console.WriteLine($"string-limit-surrogate-read=ok={surrogateLimitedOk};overlong={FormatString(surrogateLimitedTarget.Name)}");

writer.Reset();
limitedSerializer.Serialize(writer, new StringArrayLimitPacket { Names = new[] { "abcdef", "", "xy" } });
var limitedArrayBytes = Convert.ToHexString(writer.Data.AsSpan(0, writer.Length));
writer.Reset();
writer.PutArray(new[] { "abcdef", "xy" });
var limitedArrayTarget = new StringArrayLimitPacket();
var limitedArrayOk = limitedSerializer.Deserialize(new NetDataReader(writer.Data, 0, writer.Length), limitedArrayTarget);
Console.WriteLine($"string-array-limit={limitedArrayBytes};ok={limitedArrayOk};values={string.Join(",", limitedArrayTarget.Names.Select(v => v == "" ? "<empty>" : v))}");

writer.Reset();
serializer.Serialize(writer, new NullReferencePacket { Name = null!, Data = null!, Values = null!, Labels = null! });
var nullReferenceBytes = Convert.ToHexString(writer.Data.AsSpan(0, writer.Length));
var nullReferenceTarget = new NullReferencePacket
{
    Name = "old",
    Data = new byte[] { 1, 2, 3 },
    Values = new[] { 4, 5 },
    Labels = new[] { "old" },
};
var nullReferenceOk = serializer.Deserialize(new NetDataReader(writer.Data, 0, writer.Length), nullReferenceTarget);
Console.WriteLine($"null-references={nullReferenceBytes};ok={nullReferenceOk};name={FormatString(nullReferenceTarget.Name)};data-null={nullReferenceTarget.Data is null};data-len={nullReferenceTarget.Data?.Length ?? -1};values-null={nullReferenceTarget.Values is null};values-len={nullReferenceTarget.Values?.Length ?? -1};labels-null={nullReferenceTarget.Labels is null};labels-len={nullReferenceTarget.Labels?.Length ?? -1}");

foreach (var name in new[] { "NatIntroduceRequestPacket", "NatIntroduceResponsePacket", "NatPunchPacket" })
{
    writer.Reset();
    var type = typeof(LiteNetLib.NatPunchModule).GetNestedType(name, BindingFlags.NonPublic)!;
    var natPacket = Activator.CreateInstance(type)!;
    foreach (var property in type.GetProperties(BindingFlags.Instance | BindingFlags.Public))
    {
        if (property.PropertyType == typeof(IPEndPoint) && property.Name == "Internal")
            property.SetValue(natPacket, new IPEndPoint(IPAddress.Parse("10.1.2.3"), 10001));
        else if (property.PropertyType == typeof(IPEndPoint) && property.Name == "External")
            property.SetValue(natPacket, new IPEndPoint(IPAddress.Parse("203.0.113.9"), 20002));
        else if (property.PropertyType == typeof(string))
            property.SetValue(natPacket, "nat-token");
        else if (property.PropertyType == typeof(bool))
            property.SetValue(natPacket, true);
    }
    var method = typeof(NetPacketProcessor).GetMethods()
        .Single(m => m.Name == "Write" && m.IsGenericMethodDefinition && m.GetParameters().Length == 2)
        .MakeGenericMethod(type);
    method.Invoke(processor, new[] { writer, natPacket });
    Console.WriteLine($"nat-{name}={type}={Convert.ToHexString(writer.Data.AsSpan(0, writer.Length))}");
}

static void PrintUnsupported(string label, Action action)
{
    try
    {
        action();
        Console.WriteLine($"{label}=OK");
    }
    catch (Exception ex)
    {
        Console.WriteLine($"{label}={ex.GetType().Name}:{ex.Message}");
    }
}

static string FormatString(string value) => value == "" ? "<empty>" : value;

public struct InteropPacket : INetSerializable
{
    public int ID;
    public string Name;

    public void Serialize(NetDataWriter writer)
    {
        writer.Put(ID);
        writer.Put(Name);
    }

    public void Deserialize(NetDataReader reader)
    {
        ID = reader.GetInt();
        Name = reader.GetString();
    }
}

public sealed class ReflectedPacket
{
    public int ID { get; set; }
    public string Name { get; set; } = "";
    public short Score { get; set; }
    public byte[] Data { get; set; } = Array.Empty<byte>();
    public int[] Values { get; set; } = Array.Empty<int>();
}

public enum ByteMode : byte
{
    Alpha = 1,
    Beta = 2,
}

public enum IntMode
{
    Gamma = 300,
}

public sealed class ExtendedPacket
{
    public Guid ID { get; set; }
    public IPEndPoint Address { get; set; } = new(IPAddress.Loopback, 0);
    public ByteMode ByteMode { get; set; }
    public IntMode IntMode { get; set; }
}

public sealed class SpecialArrayPacket
{
    public Guid[] IDs { get; set; } = Array.Empty<Guid>();
    public IPEndPoint[] Addresses { get; set; } = Array.Empty<IPEndPoint>();
}

public readonly struct CustomNestedValue
{
    public CustomNestedValue(int x, string label)
    {
        X = x;
        Label = label;
    }

    public int X { get; }
    public string Label { get; }
}

public sealed class CustomNestedPacket
{
    public int ID { get; set; }
    public CustomNestedValue Nested { get; set; }
    public CustomNestedValue[] Items { get; set; } = Array.Empty<CustomNestedValue>();
}

public sealed class ListMutationPacket
{
    public int ID { get; set; }
    public List<CustomNestedValue> Values { get; set; } = new();
}

public sealed class NestedSerializablePacket
{
    public int ID { get; set; }
    public NestedSerializableClass Value { get; set; } = new();
    public NestedSerializableClass[] Items { get; set; } = Array.Empty<NestedSerializableClass>();
}

public sealed class NestedSerializableClass : INetSerializable
{
    public NestedSerializableClass()
    {
    }

    public NestedSerializableClass(int x, string label)
    {
        X = x;
        Label = label;
    }

    public int X { get; set; }
    public string Label { get; set; } = "";

    public void Serialize(NetDataWriter writer)
    {
        writer.Put(X);
        writer.Put(Label);
    }

    public void Deserialize(NetDataReader reader)
    {
        X = reader.GetInt();
        Label = reader.GetString();
    }
}

public sealed class UnsupportedListPacket
{
    public List<int> Values { get; set; } = new();
}

public enum LongMode : long
{
    Value = 1,
}

public sealed class UnsupportedEnumPacket
{
    public LongMode Mode { get; set; }
}

public sealed class UnsupportedEnumArrayPacket
{
    public ByteMode[] Modes { get; set; } = Array.Empty<ByteMode>();
}

public sealed class UnsupportedEnumListPacket
{
    public List<ByteMode> Modes { get; set; } = new();
}

public sealed class UnsupportedDictionaryPacket
{
    public Dictionary<string, int> Values { get; set; } = new();
}

public sealed class IgnoredMetadataPacket
{
    public int ID { get; set; }
    [IgnoreDataMember]
    public int Ignored { get; set; }
    public string Name { get; set; } = "";
}

public sealed class PropertyOrderingPacket
{
    public int Zeta { get; set; }
    public string Alpha { get; set; } = "";
    public byte Middle { get; set; }
}

public sealed class DataMemberMetadataPacket
{
    public int Later { get; set; }
    [DataMember(Order = -10, Name = "renamed")]
    public string Earlier { get; set; } = "";
    public byte Tail { get; set; }
}

public sealed class AccessorMetadataPacket
{
    public AccessorMetadataPacket()
    {
        PrivateSet = 77;
        GetOnly = 88;
    }

    public int Public { get; set; }
    public int PrivateSet { get; private set; }
    public int GetOnly { get; }
    public string Name { get; set; } = "";
}

public sealed class PrimitiveParityPacket
{
    public bool Flag { get; set; }
    public sbyte SByte { get; set; }
    public byte Byte { get; set; }
    public short Short { get; set; }
    public ushort UShort { get; set; }
    public int Int { get; set; }
    public uint UInt { get; set; }
    public long Long { get; set; }
    public ulong ULong { get; set; }
    public float Float { get; set; }
    public double Double { get; set; }
    public char Char { get; set; }
    public bool[] Flags { get; set; } = Array.Empty<bool>();
    public sbyte[] SBytes { get; set; } = Array.Empty<sbyte>();
    public byte[] Bytes { get; set; } = Array.Empty<byte>();
    public short[] Shorts { get; set; } = Array.Empty<short>();
    public ushort[] UShorts { get; set; } = Array.Empty<ushort>();
    public int[] Ints { get; set; } = Array.Empty<int>();
    public uint[] UInts { get; set; } = Array.Empty<uint>();
    public long[] Longs { get; set; } = Array.Empty<long>();
    public ulong[] ULongs { get; set; } = Array.Empty<ulong>();
    public float[] Floats { get; set; } = Array.Empty<float>();
    public double[] Doubles { get; set; } = Array.Empty<double>();
    public char[] Chars { get; set; } = Array.Empty<char>();
}

public sealed class StringLimitPacket
{
    public string Name { get; set; } = "";
}

public sealed class StringArrayLimitPacket
{
    public string[] Names { get; set; } = Array.Empty<string>();
}

public sealed class NullReferencePacket
{
    public string Name { get; set; } = "";
    public byte[] Data { get; set; } = Array.Empty<byte>();
    public int[] Values { get; set; } = Array.Empty<int>();
    public string[] Labels { get; set; } = Array.Empty<string>();
}
