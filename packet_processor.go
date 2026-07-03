package litenetlib

import (
	"errors"
	"fmt"
	"reflect"
)

const (
	fnv1Offset64 = 14695981039346656037
	fnv1Prime64  = 1099511628211
)

// NetSerializable is the explicit LiteNetLib packet serialization contract.
type NetSerializable interface {
	Serialize(*DataWriter)
	Deserialize(*DataReader) error
}

// PacketConstructor constructs a packet instance for deserialization.
type PacketConstructor[T NetSerializable] func() T

type packetHandler func(*DataReader, any) error

// NetPacketProcessor writes and dispatches packets by LiteNetLib type hash.
type NetPacketProcessor struct {
	serializer *NetSerializer
	handlers   map[uint64]packetHandler
}

// NewNetPacketProcessor returns an empty packet processor.
func NewNetPacketProcessor() *NetPacketProcessor {
	return &NetPacketProcessor{
		serializer: NewNetSerializer(),
		handlers:   make(map[uint64]packetHandler),
	}
}

// TypeHash returns LiteNetLib's 64-bit FNV-1 hash for typeName.
func TypeHash(typeName string) uint64 {
	hash := uint64(fnv1Offset64)
	for _, ch := range typeName {
		hash ^= uint64(ch)
		hash *= fnv1Prime64
	}
	return hash
}

// TypeHashOf hashes the reflected Go type name.
func TypeHashOf[T any]() uint64 {
	return TypeHash(typeNameOf[T]())
}

// Write writes a hashed packet header and serialized packet body.
func (p *NetPacketProcessor) Write(w *DataWriter, typeName string, packet any) error {
	w.PutULong(TypeHash(typeName))
	return p.netSerializer().Serialize(w, packet)
}

// RegisterPacketProcessorNestedType registers a custom nested type codec.
func RegisterPacketProcessorNestedType[T any](p *NetPacketProcessor, writer NestedTypeWriter[T], reader NestedTypeReader[T]) error {
	if p == nil {
		return fmt.Errorf("%w: nil packet processor", ErrInvalidType)
	}
	return RegisterNestedType(p.netSerializer(), writer, reader)
}

// RegisterPacketProcessorNestedNetSerializable registers a nested packet type.
func RegisterPacketProcessorNestedNetSerializable[T NetSerializable](p *NetPacketProcessor, constructor func() T) error {
	if p == nil {
		return fmt.Errorf("%w: nil packet processor", ErrInvalidType)
	}
	return RegisterNestedNetSerializable(p.netSerializer(), constructor)
}

// WritePacket writes packet with a type hash using a temporary serializer.
func WritePacket(w *DataWriter, typeName string, packet any) error {
	w.PutULong(TypeHash(typeName))
	return NewNetSerializer().Serialize(w, packet)
}

// WriteNetSerializable writes an explicit NetSerializable packet.
func (p *NetPacketProcessor) WriteNetSerializable(w *DataWriter, typeName string, packet NetSerializable) {
	w.PutULong(TypeHash(typeName))
	packet.Serialize(w)
}

// WriteNetSerializable writes an explicit NetSerializable packet.
func WriteNetSerializable(w *DataWriter, typeName string, packet NetSerializable) {
	w.PutULong(TypeHash(typeName))
	packet.Serialize(w)
}

// SubscribeNetSerializable registers a non-generic NetSerializable handler.
func (p *NetPacketProcessor) SubscribeNetSerializable(typeName string, constructor func() NetSerializable, onReceive func(NetSerializable, any) error) {
	p.ensureHandlers()
	p.handlers[TypeHash(typeName)] = func(r *DataReader, userData any) error {
		packet := constructor()
		if err := packet.Deserialize(r); err != nil {
			return err
		}
		if onReceive == nil {
			return nil
		}
		return onReceive(packet, userData)
	}
}

// SubscribeNetSerializable registers a typed NetSerializable handler.
func SubscribeNetSerializable[T NetSerializable](p *NetPacketProcessor, typeName string, constructor PacketConstructor[T], onReceive func(T, any) error) {
	p.SubscribeNetSerializable(typeName, func() NetSerializable {
		return constructor()
	}, func(packet NetSerializable, userData any) error {
		if onReceive == nil {
			return nil
		}
		typed, ok := packet.(T)
		if !ok {
			return fmt.Errorf("litenetlib: packet type mismatch for %s", typeName)
		}
		return onReceive(typed, userData)
	})
}

// Subscribe registers a reflection-serialized packet handler.
func (p *NetPacketProcessor) Subscribe(typeName string, constructor func() any, onReceive func(any, any) error) {
	p.ensureHandlers()
	p.handlers[TypeHash(typeName)] = func(r *DataReader, userData any) error {
		packet := constructor()
		if err := p.netSerializer().Deserialize(r, packet); err != nil {
			return err
		}
		if onReceive == nil {
			return nil
		}
		return onReceive(packet, userData)
	}
}

// Subscribe registers a typed reflection-serialized packet handler.
func Subscribe[T any](p *NetPacketProcessor, typeName string, constructor func() T, onReceive func(T, any) error) {
	p.Subscribe(typeName, func() any {
		return constructor()
	}, func(packet any, userData any) error {
		if onReceive == nil {
			return nil
		}
		typed, ok := packet.(T)
		if !ok {
			return fmt.Errorf("litenetlib: packet type mismatch for %s", typeName)
		}
		return onReceive(typed, userData)
	})
}

// ReadPacket reads one hashed packet and invokes its subscription handler.
func (p *NetPacketProcessor) ReadPacket(r *DataReader, userData any) error {
	hash, err := r.ULong()
	if err != nil {
		return err
	}
	handler, ok := p.handlers[hash]
	if !ok {
		return fmt.Errorf("%w: %d", ErrUndefinedPacket, hash)
	}
	return handler(r, userData)
}

// ReadAllPackets reads packet records until r is exhausted.
func (p *NetPacketProcessor) ReadAllPackets(r *DataReader, userData any) error {
	for !r.End() {
		if err := p.ReadPacket(r, userData); err != nil {
			return err
		}
	}
	return nil
}

// RemoveSubscription removes the handler registered for typeName.
func RemoveSubscription(p *NetPacketProcessor, typeName string) bool {
	if p == nil || p.handlers == nil {
		return false
	}
	hash := TypeHash(typeName)
	if _, ok := p.handlers[hash]; !ok {
		return false
	}
	delete(p.handlers, hash)
	return true
}

func (p *NetPacketProcessor) ensureHandlers() {
	if p.handlers == nil {
		p.handlers = make(map[uint64]packetHandler)
	}
}

func (p *NetPacketProcessor) netSerializer() *NetSerializer {
	if p.serializer == nil {
		p.serializer = NewNetSerializer()
	}
	return p.serializer
}

func typeNameOf[T any]() string {
	var zero T
	t := reflect.TypeOf(zero)
	if t == nil {
		return ""
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.PkgPath() == "" {
		return t.String()
	}
	return t.PkgPath() + "." + t.Name()
}

// ErrUndefinedPacket is returned when no packet handler matches the type hash.
var ErrUndefinedPacket = errors.New("litenetlib: undefined packet")
