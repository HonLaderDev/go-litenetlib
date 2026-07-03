package litenetlib

import (
	"encoding/hex"
	"errors"
	"net"
	"reflect"
	"strings"
	"testing"
)

type processorTestPacket struct {
	ID   int32
	Name string
}

type reflectedProcessorTestPacket struct {
	ID     int
	Name   string
	Score  int16
	Data   []byte
	Values []int32
}

type extendedProcessorTestPacket struct {
	ID       Guid
	Address  IPEndPoint
	ByteMode EnumByte
	IntMode  EnumInt
}

type specialArrayPacket struct {
	IDs       []Guid
	Addresses []IPEndPoint
}

type customNestedValue struct {
	X     int32
	Label string
}

type customNestedPacket struct {
	ID     int32
	Nested customNestedValue
	Items  []customNestedValue
}

type serializerListMutationPacket struct {
	ID     int32
	Values []int32
}

type serializerCustomNestedListPacket struct {
	ID     int32
	Values []customNestedValue
}

type serializerNestedNetSerializablePacket struct {
	ID    int32
	Value *nestedNetSerializableValue
	Items []*nestedNetSerializableValue
}

type nestedNetSerializableValue struct {
	X     int32
	Label string
}

type ignoredMetadataPacket struct {
	ID      int32
	Ignored int32 `litenetlib:"-"`
	Name    string
}

type propertyOrderingPacket struct {
	Zeta   int32
	Alpha  string
	Middle uint8
}

type dataMemberMetadataPacket struct {
	Later   int32
	Earlier string `litenetlib:"renamed"`
	Tail    uint8
}

type accessorMetadataPacket struct {
	Public     int32
	PrivateSet int32 `litenetlib:"-"`
	GetOnly    int32 `litenetlib:"-"`
	Name       string
}

type primitiveParityPacket struct {
	Flag    bool
	SByte   int8
	Byte    uint8
	Short   int16
	UShort  uint16
	Int     int32
	UInt    uint32
	Long    int64
	ULong   uint64
	Float   float32
	Double  float64
	Char    uint16
	Flags   []bool
	SBytes  []int8
	Bytes   []byte
	Shorts  []int16
	UShorts []uint16
	Ints    []int32
	UInts   []uint32
	Longs   []int64
	ULongs  []uint64
	Floats  []float32
	Doubles []float64
	Chars   []uint16
}

type stringLimitPacket struct {
	Name string
}

type stringArrayLimitPacket struct {
	Names []string
}

type nullReferencePacket struct {
	Name   string
	Data   []byte
	Values []int32
	Labels []string
}

type unsupportedMapPacket struct {
	Values map[string]int32
}

type unsupportedNestedPacket struct {
	Value unsupportedNestedValue
}

type unsupportedNestedValue struct {
	X int32
}

type unsupportedNilPointerPacket struct {
	Value *processorTestPacket
}

type unsupportedEnumSlicePacket struct {
	Modes []EnumByte
}

type unsupportedEnumArrayPacket struct {
	Modes [2]EnumInt
}

func (p *processorTestPacket) Serialize(w *DataWriter) {
	w.PutInt(p.ID)
	w.PutString(p.Name)
}

func (p *processorTestPacket) Deserialize(r *DataReader) error {
	id, err := r.Int()
	if err != nil {
		return err
	}
	name, err := r.String()
	if err != nil {
		return err
	}
	p.ID = id
	p.Name = name
	return nil
}

func (p *nestedNetSerializableValue) Serialize(w *DataWriter) {
	w.PutInt(p.X)
	w.PutString(p.Label)
}

func (p *nestedNetSerializableValue) Deserialize(r *DataReader) error {
	x, err := r.Int()
	if err != nil {
		return err
	}
	label, err := r.String()
	if err != nil {
		return err
	}
	p.X = x
	p.Label = label
	return nil
}

func TestTypeHashMatchesLiteNetLibFnv1(t *testing.T) {
	const typeName = "InteropPacket"
	const want uint64 = 0x59b284464e27f06e
	if got := TypeHash(typeName); got != want {
		t.Fatalf("hash = %#x want %#x", got, want)
	}
}

func TestPacketProcessorNetSerializable(t *testing.T) {
	const typeName = "InteropPacket"
	w := NewDataWriter()
	p := &processorTestPacket{ID: 42, Name: "hello"}
	WriteNetSerializable(w, typeName, p)

	assertHex(t, w.Bytes(), "6EF0274E4684B2592A000000060068656C6C6F")

	processor := NewNetPacketProcessor()
	var got *processorTestPacket
	SubscribeNetSerializable[*processorTestPacket](processor, typeName, func() *processorTestPacket {
		return &processorTestPacket{}
	}, func(packet *processorTestPacket, userData any) error {
		if userData != "peer" {
			t.Fatalf("userData = %v", userData)
		}
		got = packet
		return nil
	})

	if err := processor.ReadPacket(NewDataReader(w.Bytes()), "peer"); err != nil {
		t.Fatal(err)
	}
	if got == nil || got.ID != 42 || got.Name != "hello" {
		t.Fatalf("bad packet: %+v", got)
	}
}

func TestPacketProcessorReflectionSerializer(t *testing.T) {
	const typeName = "ReflectedPacket"
	packet := &reflectedProcessorTestPacket{
		ID:     42,
		Name:   "hello",
		Score:  7,
		Data:   []byte{1, 2, 3},
		Values: []int32{4, 5},
	}

	w := NewDataWriter()
	processor := NewNetPacketProcessor()
	if err := processor.Write(w, typeName, packet); err != nil {
		t.Fatal(err)
	}

	assertHex(t, w.Bytes(), "B72C55A7B8899DCF2A000000060068656C6C6F0700030001020302000400000005000000")

	var got *reflectedProcessorTestPacket
	Subscribe[*reflectedProcessorTestPacket](processor, typeName, func() *reflectedProcessorTestPacket {
		return &reflectedProcessorTestPacket{}
	}, func(packet *reflectedProcessorTestPacket, userData any) error {
		if userData != "peer" {
			t.Fatalf("userData = %v", userData)
		}
		got = packet
		return nil
	})

	if err := processor.ReadPacket(NewDataReader(w.Bytes()), "peer"); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, packet) {
		t.Fatalf("packet = %+v want %+v", got, packet)
	}
}

func TestPacketProcessorExtendedReflectionSerializer(t *testing.T) {
	const typeName = "ExtendedPacket"
	packet := &extendedProcessorTestPacket{
		ID:       Guid{0x33, 0x22, 0x11, 0x00, 0x55, 0x44, 0x77, 0x66, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff},
		Address:  IPEndPoint{IP: net.IPv4(127, 0, 0, 1), Port: 19132},
		ByteMode: EnumByte(2),
		IntMode:  EnumInt(300),
	}

	w := NewDataWriter()
	processor := NewNetPacketProcessor()
	if err := processor.Write(w, typeName, packet); err != nil {
		t.Fatal(err)
	}

	assertHex(t, w.Bytes(), "B838E587E85019DA33221100554477668899AABBCCDDEEFF007F000001BC4A022C010000")

	var got *extendedProcessorTestPacket
	Subscribe[*extendedProcessorTestPacket](processor, typeName, func() *extendedProcessorTestPacket {
		return &extendedProcessorTestPacket{}
	}, func(packet *extendedProcessorTestPacket, userData any) error {
		got = packet
		return nil
	})

	if err := processor.ReadPacket(NewDataReader(w.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, packet) {
		t.Fatalf("packet = %+v want %+v", got, packet)
	}
}

func TestPacketProcessorCustomNestedType(t *testing.T) {
	const typeName = "CustomNestedPacket"
	packet := &customNestedPacket{
		ID:     7,
		Nested: customNestedValue{X: 11, Label: "one"},
		Items: []customNestedValue{
			{X: 22, Label: "two"},
			{X: 33, Label: "three"},
		},
	}

	processor := NewNetPacketProcessor()
	err := RegisterPacketProcessorNestedType(processor, func(w *DataWriter, value customNestedValue) error {
		w.PutInt(value.X)
		w.PutString(value.Label)
		return nil
	}, func(r *DataReader) (customNestedValue, error) {
		x, err := r.Int()
		if err != nil {
			return customNestedValue{}, err
		}
		label, err := r.String()
		if err != nil {
			return customNestedValue{}, err
		}
		return customNestedValue{X: x, Label: label}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	w := NewDataWriter()
	if err := processor.Write(w, typeName, packet); err != nil {
		t.Fatal(err)
	}
	assertHex(t, w.Bytes(), "ED4D7CBD39BA5509070000000B00000004006F6E65020016000000040074776F2100000006007468726565")

	var got *customNestedPacket
	Subscribe[*customNestedPacket](processor, typeName, func() *customNestedPacket {
		return &customNestedPacket{}
	}, func(packet *customNestedPacket, userData any) error {
		got = packet
		return nil
	})
	if err := processor.ReadPacket(NewDataReader(w.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, packet) {
		t.Fatalf("packet = %+v want %+v", got, packet)
	}
}

func TestNetSerializerSpecialArrayParityMatchesCSharp(t *testing.T) {
	packet := &specialArrayPacket{
		IDs: []Guid{
			{0x33, 0x22, 0x11, 0x00, 0x55, 0x44, 0x77, 0x66, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff},
			{0x43, 0x32, 0x21, 0x10, 0x65, 0x54, 0x87, 0x76, 0x98, 0xa9, 0xba, 0xcb, 0xdc, 0xed, 0xfe, 0x0f},
		},
		Addresses: []IPEndPoint{
			{IP: net.IPv4(127, 0, 0, 1), Port: 19132},
			{IP: net.ParseIP("2001:db8::1"), Port: 19133},
		},
	}

	w := NewDataWriter()
	if err := NewNetSerializer().Serialize(w, packet); err != nil {
		t.Fatal(err)
	}
	assertHex(t, w.Bytes(), "020033221100554477668899AABBCCDDEEFF433221106554877698A9BACBDCEDFE0F0200007F000001BC4A0120010DB8000000000000000000000001BD4A")

	var got specialArrayPacket
	if err := NewNetSerializer().Deserialize(NewDataReader(w.Bytes()), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.IDs, packet.IDs) {
		t.Fatalf("ids = %+v want %+v", got.IDs, packet.IDs)
	}
	if len(got.Addresses) != len(packet.Addresses) {
		t.Fatalf("addresses = %+v want %+v", got.Addresses, packet.Addresses)
	}
	for i := range got.Addresses {
		if !got.Addresses[i].IP.Equal(packet.Addresses[i].IP) || got.Addresses[i].Port != packet.Addresses[i].Port {
			t.Fatalf("addresses = %+v want %+v", got.Addresses, packet.Addresses)
		}
	}
}

func TestNetSerializerReusesSliceStorageOnDeserialize(t *testing.T) {
	serializer := NewNetSerializer()
	w := NewDataWriter()
	if err := serializer.Serialize(w, &serializerListMutationPacket{
		ID:     9,
		Values: []int32{7, 8},
	}); err != nil {
		t.Fatal(err)
	}

	target := &serializerListMutationPacket{
		ID:     1,
		Values: []int32{100, 101, 102, 103},
	}
	before := &target.Values[0]
	if err := serializer.Deserialize(NewDataReader(w.Bytes()), target); err != nil {
		t.Fatal(err)
	}
	if target.ID != 9 || !reflect.DeepEqual(target.Values, []int32{7, 8}) {
		t.Fatalf("packet = %+v", target)
	}
	if before != &target.Values[0] {
		t.Fatal("slice backing array was not reused when capacity was sufficient")
	}

	w.Reset()
	if err := serializer.Serialize(w, &serializerListMutationPacket{
		ID:     10,
		Values: []int32{1, 2, 3, 4, 5},
	}); err != nil {
		t.Fatal(err)
	}
	if err := serializer.Deserialize(NewDataReader(w.Bytes()), target); err != nil {
		t.Fatal(err)
	}
	if target.ID != 10 || !reflect.DeepEqual(target.Values, []int32{1, 2, 3, 4, 5}) {
		t.Fatalf("grown packet = %+v", target)
	}
}

func TestNetSerializerCustomNestedSliceMatchesCSharpListMutation(t *testing.T) {
	serializer := NewNetSerializer()
	err := RegisterNestedType(serializer, func(w *DataWriter, value customNestedValue) error {
		w.PutInt(value.X)
		w.PutString(value.Label)
		return nil
	}, func(r *DataReader) (customNestedValue, error) {
		x, err := r.Int()
		if err != nil {
			return customNestedValue{}, err
		}
		label, err := r.String()
		if err != nil {
			return customNestedValue{}, err
		}
		return customNestedValue{X: x, Label: label}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	packet := &serializerCustomNestedListPacket{
		ID: 9,
		Values: []customNestedValue{
			{X: 7, Label: "seven"},
			{X: 8, Label: "eight"},
		},
	}
	w := NewDataWriter()
	if err := serializer.Serialize(w, packet); err != nil {
		t.Fatal(err)
	}
	assertHex(t, w.Bytes(), "090000000200070000000600736576656E0800000006006569676874")

	target := &serializerCustomNestedListPacket{
		ID: 1,
		Values: []customNestedValue{
			{X: 100, Label: "old-a"},
			{X: 101, Label: "old-b"},
			{X: 102, Label: "old-c"},
			{X: 103, Label: "old-d"},
		},
	}
	before := &target.Values[0]
	if err := serializer.Deserialize(NewDataReader(w.Bytes()), target); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(target, packet) {
		t.Fatalf("packet = %+v want %+v", target, packet)
	}
	if before != &target.Values[0] {
		t.Fatal("custom nested slice backing array was not reused")
	}
}

func TestNetSerializerCustomNestedNilSliceMatchesCSharpNullList(t *testing.T) {
	serializer := NewNetSerializer()
	err := RegisterNestedType(serializer, func(w *DataWriter, value customNestedValue) error {
		w.PutInt(value.X)
		w.PutString(value.Label)
		return nil
	}, func(r *DataReader) (customNestedValue, error) {
		x, err := r.Int()
		if err != nil {
			return customNestedValue{}, err
		}
		label, err := r.String()
		if err != nil {
			return customNestedValue{}, err
		}
		return customNestedValue{X: x, Label: label}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	w := NewDataWriter()
	if err := serializer.Serialize(w, &serializerCustomNestedListPacket{ID: 10}); err != nil {
		t.Fatal(err)
	}
	assertHex(t, w.Bytes(), "0A00000000000000")

	var got serializerCustomNestedListPacket
	if err := serializer.Deserialize(NewDataReader(w.Bytes()), &got); err != nil {
		t.Fatal(err)
	}
	if got.ID != 10 || got.Values == nil || len(got.Values) != 0 {
		t.Fatalf("packet = %+v", got)
	}
}

func TestNetSerializerNestedNetSerializableClassMatchesCSharp(t *testing.T) {
	serializer := NewNetSerializer()
	if err := RegisterNestedNetSerializable(serializer, func() *nestedNetSerializableValue {
		return &nestedNetSerializableValue{}
	}); err != nil {
		t.Fatal(err)
	}

	packet := &serializerNestedNetSerializablePacket{
		ID:    12,
		Value: &nestedNetSerializableValue{X: 13, Label: "thirteen"},
		Items: []*nestedNetSerializableValue{
			{X: 14, Label: "fourteen"},
			{X: 15, Label: "fifteen"},
		},
	}
	w := NewDataWriter()
	if err := serializer.Serialize(w, packet); err != nil {
		t.Fatal(err)
	}
	assertHex(t, w.Bytes(), "0C0000000D0000000900746869727465656E02000E0000000900666F75727465656E0F00000008006669667465656E")

	var got serializerNestedNetSerializablePacket
	if err := serializer.Deserialize(NewDataReader(w.Bytes()), &got); err != nil {
		t.Fatal(err)
	}
	if got.ID != packet.ID || got.Value == nil || got.Value.X != packet.Value.X || got.Value.Label != packet.Value.Label {
		t.Fatalf("packet = %+v", got)
	}
	if len(got.Items) != len(packet.Items) {
		t.Fatalf("items = %+v want %+v", got.Items, packet.Items)
	}
	for i := range got.Items {
		if got.Items[i] == nil || got.Items[i].X != packet.Items[i].X || got.Items[i].Label != packet.Items[i].Label {
			t.Fatalf("items = %+v want %+v", got.Items, packet.Items)
		}
	}
}

func TestNetSerializerUnsupportedDiagnostics(t *testing.T) {
	tests := []struct {
		name     string
		packet   any
		contains []string
	}{
		{
			name:     "map",
			packet:   &unsupportedMapPacket{Values: map[string]int32{"one": 1}},
			contains: []string{"Values", "unsupported type map[string]int32"},
		},
		{
			name:     "unregistered nested struct",
			packet:   &unsupportedNestedPacket{Value: unsupportedNestedValue{X: 1}},
			contains: []string{"Value", "unsupported type litenetlib.unsupportedNestedValue"},
		},
		{
			name:     "nil pointer",
			packet:   &unsupportedNilPointerPacket{},
			contains: []string{"Value", "nil pointer *litenetlib.processorTestPacket"},
		},
		{
			name:     "enum slice",
			packet:   &unsupportedEnumSlicePacket{Modes: []EnumByte{1, 2}},
			contains: []string{"Modes", "unsupported type []litenetlib.EnumByte"},
		},
		{
			name:     "enum array",
			packet:   &unsupportedEnumArrayPacket{Modes: [2]EnumInt{1, 2}},
			contains: []string{"Modes", "unsupported type [2]litenetlib.EnumInt"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := NewNetSerializer().Serialize(NewDataWriter(), tt.packet)
			if !errors.Is(err, ErrInvalidType) {
				t.Fatalf("err = %v want %v", err, ErrInvalidType)
			}
			for _, part := range tt.contains {
				if !strings.Contains(err.Error(), part) {
					t.Fatalf("err = %q missing %q", err, part)
				}
			}
		})
	}
}

func TestNetSerializerIgnoredFieldMatchesCSharpIgnoreDataMember(t *testing.T) {
	packet := &ignoredMetadataPacket{ID: 17, Ignored: 99, Name: "kept"}
	w := NewDataWriter()
	if err := NewNetSerializer().Serialize(w, packet); err != nil {
		t.Fatal(err)
	}
	assertHex(t, w.Bytes(), "1100000005006B657074")

	var got ignoredMetadataPacket
	if err := NewNetSerializer().Deserialize(NewDataReader(w.Bytes()), &got); err != nil {
		t.Fatal(err)
	}
	if got.ID != 17 || got.Name != "kept" || got.Ignored != 0 {
		t.Fatalf("packet = %+v", got)
	}
}

func TestNetSerializerPropertyOrderMatchesCSharpReflectionOrder(t *testing.T) {
	packet := &propertyOrderingPacket{Zeta: 31, Alpha: "first", Middle: 9}
	w := NewDataWriter()
	if err := NewNetSerializer().Serialize(w, packet); err != nil {
		t.Fatal(err)
	}
	assertHex(t, w.Bytes(), "1F0000000600666972737409")

	var got propertyOrderingPacket
	if err := NewNetSerializer().Deserialize(NewDataReader(w.Bytes()), &got); err != nil {
		t.Fatal(err)
	}
	if got.Zeta != 31 || got.Alpha != "first" || got.Middle != 9 {
		t.Fatalf("packet = %+v", got)
	}
}

func TestNetSerializerDataMemberMetadataIsIgnoredLikeCSharp(t *testing.T) {
	packet := &dataMemberMetadataPacket{Later: 23, Earlier: "meta", Tail: 4}
	w := NewDataWriter()
	if err := NewNetSerializer().Serialize(w, packet); err != nil {
		t.Fatal(err)
	}
	assertHex(t, w.Bytes(), "1700000005006D65746104")

	var got dataMemberMetadataPacket
	if err := NewNetSerializer().Deserialize(NewDataReader(w.Bytes()), &got); err != nil {
		t.Fatal(err)
	}
	if got.Later != 23 || got.Earlier != "meta" || got.Tail != 4 {
		t.Fatalf("packet = %+v", got)
	}
}

func TestNetSerializerAccessorMetadataMatchesCSharpPublicGetterSetterFilter(t *testing.T) {
	packet := &accessorMetadataPacket{Public: 12, PrivateSet: 77, GetOnly: 88, Name: "visible"}
	w := NewDataWriter()
	if err := NewNetSerializer().Serialize(w, packet); err != nil {
		t.Fatal(err)
	}
	assertHex(t, w.Bytes(), "0C000000080076697369626C65")

	got := accessorMetadataPacket{PrivateSet: 77, GetOnly: 88}
	if err := NewNetSerializer().Deserialize(NewDataReader(w.Bytes()), &got); err != nil {
		t.Fatal(err)
	}
	if got.Public != 12 || got.Name != "visible" || got.PrivateSet != 77 || got.GetOnly != 88 {
		t.Fatalf("packet = %+v", got)
	}
}

func TestNetSerializerPrimitiveParityMatchesCSharp(t *testing.T) {
	packet := &primitiveParityPacket{
		Flag:    true,
		SByte:   -2,
		Byte:    250,
		Short:   -1234,
		UShort:  60000,
		Int:     -123456789,
		UInt:    4000000000,
		Long:    -1234567890123456789,
		ULong:   12345678901234567890,
		Float:   1.5,
		Double:  -2.25,
		Char:    'Ж',
		Flags:   []bool{true, false, true},
		SBytes:  []int8{-1, 2},
		Bytes:   []byte{3, 4},
		Shorts:  []int16{-5, 6},
		UShorts: []uint16{7, 60000},
		Ints:    []int32{-8, 9},
		UInts:   []uint32{10, 4000000000},
		Longs:   []int64{-11, 12},
		ULongs:  []uint64{13, 12345678901234567890},
		Floats:  []float32{1.25, -3.5},
		Doubles: []float64{2.5, -4.75},
		Chars:   []uint16{'A', 'Ж'},
	}

	w := NewDataWriter()
	if err := NewNetSerializer().Serialize(w, packet); err != nil {
		t.Fatal(err)
	}
	assertHex(t, w.Bytes(), "01FEFA2EFB60EAEB32A4F800286BEEEB7E16820BEFDDEED20A1FEB8CA954AB0000C03F00000000000002C0160403000100010200FF02020003040200FBFF06000200070060EA0200F8FFFFFF0900000002000A00000000286BEE0200F5FFFFFFFFFFFFFF0C0000000000000002000D00000000000000D20A1FEB8CA954AB02000000A03F000060C00200000000000000044000000000000013C0020041001604")

	var got primitiveParityPacket
	if err := NewNetSerializer().Deserialize(NewDataReader(w.Bytes()), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(&got, packet) {
		t.Fatalf("packet = %+v want %+v", got, *packet)
	}
}

func TestNetSerializerMaxStringLengthMatchesCSharp(t *testing.T) {
	serializer := NewNetSerializerMaxStringLength(3)
	w := NewDataWriter()
	if err := serializer.Serialize(w, &stringLimitPacket{Name: "abcdef"}); err != nil {
		t.Fatal(err)
	}
	assertHex(t, w.Bytes(), "0400616263")

	overlong := NewDataWriter()
	overlong.PutString("abcdef")
	var got stringLimitPacket
	if err := serializer.Deserialize(NewDataReader(overlong.Bytes()), &got); err != nil {
		t.Fatal(err)
	}
	if got.Name != "" {
		t.Fatalf("overlong string = %q want empty", got.Name)
	}

	if err := serializer.Serialize(NewDataWriter(), &stringLimitPacket{Name: "ab😀c"}); !errors.Is(err, ErrInvalidType) {
		t.Fatalf("surrogate truncation err = %v want %v", err, ErrInvalidType)
	}

	surrogateOverlong := NewDataWriter()
	surrogateOverlong.PutString("ab😀")
	var surrogateGot stringLimitPacket
	if err := serializer.Deserialize(NewDataReader(surrogateOverlong.Bytes()), &surrogateGot); err != nil {
		t.Fatal(err)
	}
	if surrogateGot.Name != "" {
		t.Fatalf("surrogate overlong string = %q want empty", surrogateGot.Name)
	}
}

func TestNetSerializerStringArrayMaxStringLengthMatchesCSharp(t *testing.T) {
	serializer := NewNetSerializerMaxStringLength(3)
	w := NewDataWriter()
	if err := serializer.Serialize(w, &stringArrayLimitPacket{Names: []string{"abcdef", "", "xy"}}); err != nil {
		t.Fatal(err)
	}
	assertHex(t, w.Bytes(), "03000400616263000003007879")

	overlong := NewDataWriter()
	if err := NewNetSerializer().Serialize(overlong, &stringArrayLimitPacket{Names: []string{"abcdef", "xy"}}); err != nil {
		t.Fatal(err)
	}
	var got stringArrayLimitPacket
	if err := serializer.Deserialize(NewDataReader(overlong.Bytes()), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Names, []string{"", "xy"}) {
		t.Fatalf("strings = %#v want %#v", got.Names, []string{"", "xy"})
	}
}

func TestNetSerializerNullReferencesMatchCSharpEmptyValues(t *testing.T) {
	serializer := NewNetSerializer()
	w := NewDataWriter()
	if err := serializer.Serialize(w, &nullReferencePacket{}); err != nil {
		t.Fatal(err)
	}
	assertHex(t, w.Bytes(), "0000000000000000")

	got := nullReferencePacket{
		Name:   "old",
		Data:   []byte{1, 2, 3},
		Values: []int32{4, 5},
		Labels: []string{"old"},
	}
	if err := serializer.Deserialize(NewDataReader(w.Bytes()), &got); err != nil {
		t.Fatal(err)
	}
	if got.Name != "" || got.Data == nil || got.Values == nil || got.Labels == nil {
		t.Fatalf("packet = %+v", got)
	}
	if len(got.Data) != 0 || len(got.Values) != 0 || len(got.Labels) != 0 {
		t.Fatalf("packet = %+v", got)
	}

	var emptyTarget nullReferencePacket
	if err := serializer.Deserialize(NewDataReader(w.Bytes()), &emptyTarget); err != nil {
		t.Fatal(err)
	}
	if emptyTarget.Data == nil || emptyTarget.Values == nil || emptyTarget.Labels == nil {
		t.Fatalf("empty target packet = %+v", emptyTarget)
	}
}

func TestPacketProcessorReadAllPackets(t *testing.T) {
	const typeName = "InteropPacket"
	w := NewDataWriter()
	WriteNetSerializable(w, typeName, &processorTestPacket{ID: 1, Name: "one"})
	WriteNetSerializable(w, typeName, &processorTestPacket{ID: 2, Name: "two"})

	processor := NewNetPacketProcessor()
	var got []int32
	SubscribeNetSerializable[*processorTestPacket](processor, typeName, func() *processorTestPacket {
		return &processorTestPacket{}
	}, func(packet *processorTestPacket, userData any) error {
		got = append(got, packet.ID)
		return nil
	})

	if err := processor.ReadAllPackets(NewDataReader(w.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, []int32{1, 2}) {
		t.Fatalf("ids = %v", got)
	}
}

func TestPacketProcessorUndefinedPacket(t *testing.T) {
	w := NewDataWriter()
	w.PutULong(123)
	err := NewNetPacketProcessor().ReadPacket(NewDataReader(w.Bytes()), nil)
	if !errors.Is(err, ErrUndefinedPacket) {
		t.Fatalf("err = %v want %v", err, ErrUndefinedPacket)
	}
}

func assertHex(t *testing.T, got []byte, wantHex string) {
	t.Helper()
	want, err := hex.DecodeString(wantHex)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("bytes = %X want %X", got, want)
	}
}
