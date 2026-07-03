package litenetlib

import (
	"errors"
	"fmt"
	"math"
	"net"
	"reflect"
	"unicode/utf16"
)

var (
	ErrInvalidType = errors.New("litenetlib: invalid serializer type")
	ErrParsePacket = errors.New("litenetlib: parse packet")
)

// NetSerializer reflects exported struct fields into LiteNetLib-compatible data.
//
// Fields tagged `litenetlib:"-"` are ignored. Field order follows Go reflection
// order, which is intentionally covered by compatibility tests against C#.
type NetSerializer struct {
	maxStringLength int
	nestedTypes     map[reflect.Type]nestedTypeCodec
}

// NestedTypeWriter serializes a registered custom nested value.
type NestedTypeWriter[T any] func(*DataWriter, T) error

// NestedTypeReader deserializes a registered custom nested value.
type NestedTypeReader[T any] func(*DataReader) (T, error)

type nestedTypeCodec struct {
	write func(*DataWriter, reflect.Value) error
	read  func(*DataReader) (reflect.Value, error)
}

// Guid is the fixed 16-byte representation used by LiteNetLib serializers.
type Guid [16]byte

// IPEndPoint is the serializer-friendly equivalent of a UDP endpoint.
type IPEndPoint struct {
	IP   net.IP
	Port uint16
}

// EnumByte serializes an enum value as one byte.
type EnumByte uint8

// EnumInt serializes an enum value as int32.
type EnumInt int32

// NewNetSerializer returns a serializer with no string length cap.
func NewNetSerializer() *NetSerializer {
	return &NetSerializer{}
}

// NewNetSerializerMaxStringLength returns a serializer that limits strings by
// UTF-16 code units, matching LiteNetLib's max string length handling.
func NewNetSerializerMaxStringLength(maxStringLength int) *NetSerializer {
	return &NetSerializer{maxStringLength: maxStringLength}
}

// RegisterNestedType installs custom serialization for a nested Go type.
func RegisterNestedType[T any](s *NetSerializer, writer NestedTypeWriter[T], reader NestedTypeReader[T]) error {
	if s == nil {
		return fmt.Errorf("%w: nil serializer", ErrInvalidType)
	}
	if writer == nil || reader == nil {
		return fmt.Errorf("%w: nil nested type codec", ErrInvalidType)
	}
	t := typeOf[T]()
	if t == nil {
		return fmt.Errorf("%w: nil nested type", ErrInvalidType)
	}
	s.ensureNestedTypes()
	s.nestedTypes[t] = nestedTypeCodec{
		write: func(w *DataWriter, v reflect.Value) error {
			if !v.IsValid() {
				var zero T
				return writer(w, zero)
			}
			if !v.Type().AssignableTo(t) {
				if !v.Type().ConvertibleTo(t) {
					return fmt.Errorf("registered nested type %s cannot write %s", t, v.Type())
				}
				v = v.Convert(t)
			}
			return writer(w, v.Interface().(T))
		},
		read: func(r *DataReader) (reflect.Value, error) {
			value, err := reader(r)
			if err != nil {
				return reflect.Value{}, err
			}
			v := reflect.ValueOf(value)
			if !v.IsValid() {
				v = reflect.Zero(t)
			}
			if !v.Type().AssignableTo(t) {
				if !v.Type().ConvertibleTo(t) {
					return reflect.Value{}, fmt.Errorf("registered nested type %s read %s", t, v.Type())
				}
				v = v.Convert(t)
			}
			return v, nil
		},
	}
	return nil
}

// RegisterNestedNetSerializable installs a nested NetSerializable type codec.
func RegisterNestedNetSerializable[T NetSerializable](s *NetSerializer, constructor func() T) error {
	if constructor == nil {
		return fmt.Errorf("%w: nil nested type constructor", ErrInvalidType)
	}
	return RegisterNestedType(s, func(w *DataWriter, packet T) error {
		packet.Serialize(w)
		return nil
	}, func(r *DataReader) (T, error) {
		packet := constructor()
		if err := packet.Deserialize(r); err != nil {
			var zero T
			return zero, err
		}
		return packet, nil
	})
}

// Serialize writes packet's exported fields to w.
func (s *NetSerializer) Serialize(w *DataWriter, packet any) error {
	v, err := serializerValue(packet)
	if err != nil {
		return err
	}
	fields := serializerFields(v.Type())
	if len(fields) == 0 {
		return fmt.Errorf("%w: no exported fields", ErrInvalidType)
	}
	for _, field := range fields {
		if err := s.writeValue(w, v.FieldByIndex(field.Index)); err != nil {
			return fmt.Errorf("%w %s: %v", ErrInvalidType, field.Name, err)
		}
	}
	return nil
}

// Deserialize reads exported fields into packet, which must be a settable pointer.
func (s *NetSerializer) Deserialize(r *DataReader, packet any) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("%w: %v", ErrParsePacket, recovered)
		}
	}()
	v, err := serializerValue(packet)
	if err != nil {
		return err
	}
	if !v.CanSet() {
		return fmt.Errorf("%w: packet must be a settable pointer", ErrInvalidType)
	}
	fields := serializerFields(v.Type())
	if len(fields) == 0 {
		return fmt.Errorf("%w: no exported fields", ErrInvalidType)
	}
	for _, field := range fields {
		if err := s.readValue(r, v.FieldByIndex(field.Index)); err != nil {
			return fmt.Errorf("%w %s: %v", ErrParsePacket, field.Name, err)
		}
	}
	return nil
}

func serializerValue(packet any) (reflect.Value, error) {
	if packet == nil {
		return reflect.Value{}, fmt.Errorf("%w: nil packet", ErrInvalidType)
	}
	v := reflect.ValueOf(packet)
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return reflect.Value{}, fmt.Errorf("%w: nil packet", ErrInvalidType)
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return reflect.Value{}, fmt.Errorf("%w: packet must be a struct or pointer to struct", ErrInvalidType)
	}
	return v, nil
}

func serializerFields(t reflect.Type) []reflect.StructField {
	fields := make([]reflect.StructField, 0, t.NumField())
	for i := range t.NumField() {
		field := t.Field(i)
		if !field.IsExported() || field.Tag.Get("litenetlib") == "-" {
			continue
		}
		fields = append(fields, field)
	}
	return fields
}

func (s *NetSerializer) writeValue(w *DataWriter, v reflect.Value) error {
	if codec, ok := s.nestedTypeCodec(v.Type()); ok {
		return codec.write(w, v)
	}
	if v.CanInterface() {
		switch value := v.Interface().(type) {
		case Guid:
			w.PutBytes(value[:])
			return nil
		case IPEndPoint:
			return writeIPEndPoint(w, value)
		case EnumByte:
			w.PutByte(byte(value))
			return nil
		case EnumInt:
			w.PutInt(int32(value))
			return nil
		}
	}
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return fmt.Errorf("nil pointer %s", v.Type())
		}
		if v.CanInterface() {
			if packet, ok := v.Interface().(NetSerializable); ok {
				packet.Serialize(w)
				return nil
			}
		}
		return s.writeValue(w, v.Elem())
	}
	if v.CanInterface() {
		if packet, ok := v.Interface().(NetSerializable); ok {
			packet.Serialize(w)
			return nil
		}
	}
	switch v.Kind() {
	case reflect.Bool:
		w.PutBool(v.Bool())
	case reflect.Int8:
		w.PutByte(byte(int8(v.Int())))
	case reflect.Uint8:
		w.PutByte(byte(v.Uint()))
	case reflect.Int16:
		w.PutShort(int16(v.Int()))
	case reflect.Uint16:
		w.PutUShort(uint16(v.Uint()))
	case reflect.Int, reflect.Int32:
		w.PutInt(int32(v.Int()))
	case reflect.Int64:
		w.PutLong(v.Int())
	case reflect.Uint, reflect.Uint32:
		w.PutUInt(uint32(v.Uint()))
	case reflect.Uint64:
		w.PutULong(v.Uint())
	case reflect.Float32:
		w.PutFloat(float32(v.Float()))
	case reflect.Float64:
		w.PutDouble(v.Float())
	case reflect.String:
		value, err := s.limitString(v.String())
		if err != nil {
			return err
		}
		w.PutString(value)
	case reflect.Array, reflect.Slice:
		return s.writeArray(w, v)
	case reflect.Struct:
		return s.writeStruct(w, v)
	default:
		return fmt.Errorf("unsupported type %s", v.Type())
	}
	return nil
}

func (s *NetSerializer) writeStruct(w *DataWriter, v reflect.Value) error {
	if v.CanAddr() && v.Addr().CanInterface() {
		if packet, ok := v.Addr().Interface().(NetSerializable); ok {
			packet.Serialize(w)
			return nil
		}
	}
	return fmt.Errorf("unsupported type %s", v.Type())
}

func (s *NetSerializer) writeArray(w *DataWriter, v reflect.Value) error {
	elem := v.Type().Elem()
	if isEnumCompatibleType(elem) {
		return fmt.Errorf("unsupported type %s", v.Type())
	}
	length := v.Len()
	if length > math.MaxUint16 {
		return fmt.Errorf("array too long: %d", length)
	}
	if v.Kind() == reflect.Slice && v.IsNil() {
		if _, ok := s.nestedTypeCodec(v.Type().Elem()); ok {
			w.PutInt(0)
			return nil
		}
	}
	w.PutUShort(uint16(length))
	if length == 0 {
		return nil
	}
	if v.Kind() == reflect.Slice && elem.Kind() == reflect.Uint8 {
		w.PutBytes(v.Bytes())
		return nil
	}
	for i := range length {
		if err := s.writeValue(w, v.Index(i)); err != nil {
			return err
		}
	}
	return nil
}

func (s *NetSerializer) readValue(r *DataReader, v reflect.Value) error {
	if codec, ok := s.nestedTypeCodec(v.Type()); ok {
		value, err := codec.read(r)
		if err != nil {
			return err
		}
		if !value.Type().AssignableTo(v.Type()) {
			if !value.Type().ConvertibleTo(v.Type()) {
				return fmt.Errorf("registered nested type %s cannot assign to %s", value.Type(), v.Type())
			}
			value = value.Convert(v.Type())
		}
		v.Set(value)
		return nil
	}
	if v.CanSet() && v.CanInterface() {
		switch v.Interface().(type) {
		case Guid:
			b, err := r.ReadBytes(16)
			if err != nil {
				return err
			}
			var guid Guid
			copy(guid[:], b)
			v.Set(reflect.ValueOf(guid))
			return nil
		case IPEndPoint:
			endPoint, err := readIPEndPoint(r)
			if err != nil {
				return err
			}
			v.Set(reflect.ValueOf(endPoint))
			return nil
		case EnumByte:
			value, err := r.Byte()
			if err != nil {
				return err
			}
			v.Set(reflect.ValueOf(EnumByte(value)))
			return nil
		case EnumInt:
			value, err := r.Int()
			if err != nil {
				return err
			}
			v.Set(reflect.ValueOf(EnumInt(value)))
			return nil
		}
	}
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		if v.CanInterface() {
			if packet, ok := v.Interface().(NetSerializable); ok {
				return packet.Deserialize(r)
			}
		}
		return s.readValue(r, v.Elem())
	}
	if v.CanAddr() && v.Addr().CanInterface() {
		if packet, ok := v.Addr().Interface().(NetSerializable); ok {
			return packet.Deserialize(r)
		}
	}
	switch v.Kind() {
	case reflect.Bool:
		value, err := r.Bool()
		if err != nil {
			return err
		}
		v.SetBool(value)
	case reflect.Int8:
		value, err := r.Byte()
		if err != nil {
			return err
		}
		v.SetInt(int64(int8(value)))
	case reflect.Uint8:
		value, err := r.Byte()
		if err != nil {
			return err
		}
		v.SetUint(uint64(value))
	case reflect.Int16:
		value, err := r.Short()
		if err != nil {
			return err
		}
		v.SetInt(int64(value))
	case reflect.Uint16:
		value, err := r.UShort()
		if err != nil {
			return err
		}
		v.SetUint(uint64(value))
	case reflect.Int, reflect.Int32:
		value, err := r.Int()
		if err != nil {
			return err
		}
		v.SetInt(int64(value))
	case reflect.Int64:
		value, err := r.Long()
		if err != nil {
			return err
		}
		v.SetInt(value)
	case reflect.Uint, reflect.Uint32:
		value, err := r.UInt()
		if err != nil {
			return err
		}
		v.SetUint(uint64(value))
	case reflect.Uint64:
		value, err := r.ULong()
		if err != nil {
			return err
		}
		v.SetUint(value)
	case reflect.Float32:
		value, err := r.Float()
		if err != nil {
			return err
		}
		v.SetFloat(float64(value))
	case reflect.Float64:
		value, err := r.Double()
		if err != nil {
			return err
		}
		v.SetFloat(value)
	case reflect.String:
		value, err := r.String()
		if err != nil {
			return err
		}
		if s.maxStringLength > 0 && utf16CodeUnitCount(value) > s.maxStringLength {
			value = ""
		}
		v.SetString(value)
	case reflect.Array, reflect.Slice:
		return s.readArray(r, v)
	default:
		return fmt.Errorf("unsupported type %s", v.Type())
	}
	return nil
}

func (s *NetSerializer) readArray(r *DataReader, v reflect.Value) error {
	elem := v.Type().Elem()
	if isEnumCompatibleType(elem) {
		return fmt.Errorf("unsupported type %s", v.Type())
	}
	length, err := r.UShort()
	if err != nil {
		return err
	}
	n := int(length)
	if v.Kind() == reflect.Array {
		if n != v.Len() {
			return fmt.Errorf("array length %d does not match %d", n, v.Len())
		}
		for i := range n {
			if err := s.readValue(r, v.Index(i)); err != nil {
				return err
			}
		}
		return nil
	}
	if n == 0 {
		v.Set(reflect.MakeSlice(v.Type(), 0, 0))
		return nil
	}
	if elem.Kind() == reflect.Uint8 {
		b, err := r.ReadBytes(n)
		if err != nil {
			return err
		}
		v.SetBytes(append(v.Bytes()[:0], b...))
		return nil
	}
	slice := v
	if slice.Cap() < n {
		slice = reflect.MakeSlice(v.Type(), n, n)
	} else {
		slice = slice.Slice(0, n)
	}
	for i := range n {
		if err := s.readValue(r, slice.Index(i)); err != nil {
			return err
		}
	}
	v.Set(slice)
	return nil
}

func (s *NetSerializer) limitString(value string) (string, error) {
	if s.maxStringLength <= 0 {
		return value, nil
	}
	units := utf16.Encode([]rune(value))
	if len(units) <= s.maxStringLength {
		return value, nil
	}
	units = units[:s.maxStringLength]
	if len(units) > 0 && isHighSurrogate(units[len(units)-1]) {
		return "", fmt.Errorf("invalid UTF-16 truncation")
	}
	return string(utf16.Decode(units)), nil
}

func utf16CodeUnitCount(value string) int {
	return len(utf16.Encode([]rune(value)))
}

func isHighSurrogate(unit uint16) bool {
	return unit >= 0xd800 && unit <= 0xdbff
}

func (s *NetSerializer) ensureNestedTypes() {
	if s.nestedTypes == nil {
		s.nestedTypes = make(map[reflect.Type]nestedTypeCodec)
	}
}

func (s *NetSerializer) nestedTypeCodec(t reflect.Type) (nestedTypeCodec, bool) {
	if s == nil || s.nestedTypes == nil || t == nil {
		return nestedTypeCodec{}, false
	}
	codec, ok := s.nestedTypes[t]
	return codec, ok
}

func typeOf[T any]() reflect.Type {
	return reflect.TypeOf((*T)(nil)).Elem()
}

func isEnumCompatibleType(t reflect.Type) bool {
	if t == nil {
		return false
	}
	return t == typeOf[EnumByte]() || t == typeOf[EnumInt]()
}

func writeIPEndPoint(w *DataWriter, value IPEndPoint) error {
	ip4 := value.IP.To4()
	if ip4 != nil {
		w.PutByte(0)
		w.PutBytes(ip4)
		w.PutUShort(value.Port)
		return nil
	}
	ip16 := value.IP.To16()
	if ip16 == nil {
		return fmt.Errorf("unsupported IP address %v", value.IP)
	}
	w.PutByte(1)
	w.PutBytes(ip16)
	w.PutUShort(value.Port)
	return nil
}

func readIPEndPoint(r *DataReader) (IPEndPoint, error) {
	family, err := r.Byte()
	if err != nil {
		return IPEndPoint{}, err
	}
	var size int
	switch family {
	case 0:
		size = net.IPv4len
	case 1:
		size = net.IPv6len
	default:
		return IPEndPoint{}, fmt.Errorf("unsupported address family flag %d", family)
	}
	b, err := r.ReadBytes(size)
	if err != nil {
		return IPEndPoint{}, err
	}
	port, err := r.UShort()
	if err != nil {
		return IPEndPoint{}, err
	}
	ip := make(net.IP, size)
	copy(ip, b)
	if family == 0 {
		ip = net.IPv4(ip[0], ip[1], ip[2], ip[3])
	}
	return IPEndPoint{IP: ip, Port: port}, nil
}
