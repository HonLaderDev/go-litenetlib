package litenetlib

import (
	"encoding/binary"
	"errors"
	"math"
	"unicode/utf16"
	"unicode/utf8"
)

// DataWriter writes LiteNetLib-compatible primitive values to a byte buffer.
type DataWriter struct {
	data []byte
}

// NewDataWriter returns a writer with the default initial capacity.
func NewDataWriter() *DataWriter {
	return &DataWriter{data: make([]byte, 0, 64)}
}

// NewDataWriterSize returns a writer with the requested initial capacity.
func NewDataWriterSize(size int) *DataWriter {
	return &DataWriter{data: make([]byte, 0, size)}
}

// Reset clears the writer while retaining its backing storage.
func (w *DataWriter) Reset() {
	w.data = w.data[:0]
}

// Bytes returns the writer buffer without copying it.
func (w *DataWriter) Bytes() []byte {
	return w.data
}

// CopyBytes returns a copy of the writer buffer.
func (w *DataWriter) CopyBytes() []byte {
	return append([]byte(nil), w.data...)
}

// Len returns the current buffer length.
func (w *DataWriter) Len() int {
	return len(w.data)
}

// PutByte writes one byte.
func (w *DataWriter) PutByte(v byte) {
	w.data = append(w.data, v)
}

// PutSByte writes one signed byte.
func (w *DataWriter) PutSByte(v int8) {
	w.PutByte(byte(v))
}

// PutBool writes a LiteNetLib bool as one byte.
func (w *DataWriter) PutBool(v bool) {
	if v {
		w.PutByte(1)
		return
	}
	w.PutByte(0)
}

// PutBytes writes v without a length prefix.
func (w *DataWriter) PutBytes(v []byte) {
	w.data = append(w.data, v...)
}

// PutSBytes writes signed bytes without a length prefix.
func (w *DataWriter) PutSBytes(v []int8) {
	for _, b := range v {
		w.PutSByte(b)
	}
}

// PutBytesWithLength writes a ushort length followed by the byte payload.
func (w *DataWriter) PutBytesWithLength(v []byte) {
	length := uint16(len(v))
	w.PutUShort(length)
	w.PutBytes(v[:int(length)])
}

// PutSBytesWithLength writes signed bytes with a ushort length prefix.
func (w *DataWriter) PutSBytesWithLength(v []int8) {
	length := uint16(len(v))
	w.PutUShort(length)
	w.PutSBytes(v[:int(length)])
}

// PutString writes a LiteNetLib small string.
//
// Non-empty strings are encoded as ushort byte length plus one, followed by
// UTF-8 bytes. Empty strings are encoded as length zero.
func (w *DataWriter) PutString(v string) {
	if v == "" {
		w.PutUShort(0)
		return
	}
	b := []byte(v)
	if len(b)+1 > int(^uint16(0)) {
		panic("litenetlib: string too long")
	}
	w.PutUShort(uint16(len(b) + 1))
	w.PutBytes(b)
}

// PutStringMax writes at most maxLength UTF-16 code units of v.
//
// This mirrors LiteNetLib's string max-length behavior. Truncating between a
// UTF-16 surrogate pair returns an error instead of writing invalid text.
func (w *DataWriter) PutStringMax(v string, maxLength int) error {
	value, err := limitUTF16String(v, maxLength)
	if err != nil {
		return err
	}
	if value == "" {
		w.PutUShort(0)
		return nil
	}
	b := []byte(value)
	if len(b)+1 > int(^uint16(0)) {
		return errors.New("litenetlib: string too long")
	}
	w.PutUShort(uint16(len(b) + 1))
	w.PutBytes(b)
	return nil
}

// PutLargeString writes an int32 length followed by UTF-8 bytes.
func (w *DataWriter) PutLargeString(v string) {
	if v == "" {
		w.PutInt(0)
		return
	}
	b := []byte(v)
	w.PutInt(int32(len(b)))
	w.PutBytes(b)
}

// PutUShort writes a uint16 in little-endian order.
func (w *DataWriter) PutUShort(v uint16) {
	w.data = binary.LittleEndian.AppendUint16(w.data, v)
}

// PutShort writes an int16 in little-endian order.
func (w *DataWriter) PutShort(v int16) {
	w.PutUShort(uint16(v))
}

// PutUInt writes a uint32 in little-endian order.
func (w *DataWriter) PutUInt(v uint32) {
	w.data = binary.LittleEndian.AppendUint32(w.data, v)
}

// PutInt writes an int32 in little-endian order.
func (w *DataWriter) PutInt(v int32) {
	w.PutUInt(uint32(v))
}

// PutULong writes a uint64 in little-endian order.
func (w *DataWriter) PutULong(v uint64) {
	w.data = binary.LittleEndian.AppendUint64(w.data, v)
}

// PutLong writes an int64 in little-endian order.
func (w *DataWriter) PutLong(v int64) {
	w.PutULong(uint64(v))
}

// PutFloat writes a float32 in little-endian IEEE 754 form.
func (w *DataWriter) PutFloat(v float32) {
	w.PutUInt(math.Float32bits(v))
}

// PutDouble writes a float64 in little-endian IEEE 754 form.
func (w *DataWriter) PutDouble(v float64) {
	w.PutULong(math.Float64bits(v))
}

// DataReader reads LiteNetLib-compatible primitive values from a byte slice.
type DataReader struct {
	data []byte
	pos  int
}

// NewDataReader returns a reader over data.
func NewDataReader(data []byte) *DataReader {
	return &DataReader{data: data}
}

// Reset points the reader at new data and resets the position to zero.
func (r *DataReader) Reset(data []byte) {
	r.data = data
	r.pos = 0
}

// Position returns the current read offset.
func (r *DataReader) Position() int {
	return r.pos
}

// Available returns the unread byte count.
func (r *DataReader) Available() int {
	return len(r.data) - r.pos
}

// End reports whether all bytes have been consumed.
func (r *DataReader) End() bool {
	return r.pos == len(r.data)
}

// Bytes returns the underlying reader buffer.
func (r *DataReader) Bytes() []byte {
	return r.data
}

// ReadBytes returns the next n bytes and advances the read position.
//
// The returned slice aliases the reader buffer.
func (r *DataReader) ReadBytes(n int) ([]byte, error) {
	if n < 0 || r.Available() < n {
		return nil, errors.New("litenetlib: not enough data")
	}
	b := r.data[r.pos : r.pos+n]
	r.pos += n
	return b, nil
}

// Byte reads one byte.
func (r *DataReader) Byte() (byte, error) {
	b, err := r.ReadBytes(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

// SByte reads one signed byte.
func (r *DataReader) SByte() (int8, error) {
	b, err := r.Byte()
	return int8(b), err
}

// Bool reads a LiteNetLib bool encoded as one byte.
func (r *DataReader) Bool() (bool, error) {
	b, err := r.Byte()
	return b != 0, err
}

// UShort reads a little-endian uint16.
func (r *DataReader) UShort() (uint16, error) {
	b, err := r.ReadBytes(2)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint16(b), nil
}

// Short reads a little-endian int16.
func (r *DataReader) Short() (int16, error) {
	v, err := r.UShort()
	return int16(v), err
}

// UInt reads a little-endian uint32.
func (r *DataReader) UInt() (uint32, error) {
	b, err := r.ReadBytes(4)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(b), nil
}

// Int reads a little-endian int32.
func (r *DataReader) Int() (int32, error) {
	v, err := r.UInt()
	return int32(v), err
}

// ULong reads a little-endian uint64.
func (r *DataReader) ULong() (uint64, error) {
	b, err := r.ReadBytes(8)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b), nil
}

// Long reads a little-endian int64.
func (r *DataReader) Long() (int64, error) {
	v, err := r.ULong()
	return int64(v), err
}

// Float reads a little-endian IEEE 754 float32.
func (r *DataReader) Float() (float32, error) {
	v, err := r.UInt()
	return math.Float32frombits(v), err
}

// Double reads a little-endian IEEE 754 float64.
func (r *DataReader) Double() (float64, error) {
	v, err := r.ULong()
	return math.Float64frombits(v), err
}

// String reads a LiteNetLib small string.
func (r *DataReader) String() (string, error) {
	n, err := r.UShort()
	if err != nil {
		return "", err
	}
	if n == 0 {
		return "", nil
	}
	return r.readStringBytes(int(n-1), 0, true)
}

// StringMax reads a small string and returns empty when it exceeds maxLength
// UTF-16 code units, matching LiteNetLib's max-length reader behavior.
func (r *DataReader) StringMax(maxLength int) (string, error) {
	n, err := r.UShort()
	if err != nil {
		return "", err
	}
	if n == 0 {
		return "", nil
	}
	return r.readStringBytes(int(n-1), maxLength, true)
}

// GetLargeString reads an int32-length-prefixed UTF-8 string.
func (r *DataReader) GetLargeString() (string, error) {
	n, err := r.Int()
	if err != nil {
		return "", err
	}
	if n <= 0 {
		return "", nil
	}
	return r.readStringBytes(int(n), 0, true)
}

func (r *DataReader) readStringBytes(n int, maxLength int, advance bool) (string, error) {
	if n < 0 || r.Available() < n {
		return "", errors.New("litenetlib: not enough data")
	}
	b := r.data[r.pos : r.pos+n]
	value, err := decodeUTF8String(b, maxLength)
	if err != nil {
		return "", err
	}
	if advance {
		r.pos += n
	}
	return value, nil
}

func decodeUTF8String(b []byte, maxLength int) (string, error) {
	if !utf8.Valid(b) {
		return "", errors.New("litenetlib: invalid utf-8 string")
	}
	value := string(b)
	if maxLength > 0 && utf16CodeUnitLen(value) > maxLength {
		return "", nil
	}
	return value, nil
}

func utf16CodeUnitLen(value string) int {
	return len(utf16.Encode([]rune(value)))
}

func limitUTF16String(value string, maxLength int) (string, error) {
	if maxLength <= 0 {
		return value, nil
	}
	units := utf16.Encode([]rune(value))
	if len(units) <= maxLength {
		return value, nil
	}
	units = units[:maxLength]
	if len(units) > 0 && isHighSurrogate(units[len(units)-1]) {
		return "", errors.New("litenetlib: invalid UTF-16 truncation")
	}
	return string(utf16.Decode(units)), nil
}

// GetBytesWithLength reads a ushort-length-prefixed byte slice and copies it.
func (r *DataReader) GetBytesWithLength() ([]byte, error) {
	n, err := r.UShort()
	if err != nil {
		return nil, err
	}
	b, err := r.ReadBytes(int(n))
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), b...), nil
}

// GetSBytesWithLength reads signed bytes from a ushort-length-prefixed payload.
func (r *DataReader) GetSBytesWithLength() ([]int8, error) {
	b, err := r.GetBytesWithLength()
	if err != nil {
		return nil, err
	}
	result := make([]int8, len(b))
	for i, v := range b {
		result[i] = int8(v)
	}
	return result, nil
}

// GetRemainingBytes copies all remaining bytes and advances to the end.
func (r *DataReader) GetRemainingBytes() []byte {
	if r.Available() == 0 {
		return []byte{}
	}
	b := append([]byte(nil), r.data[r.pos:]...)
	r.pos = len(r.data)
	return b
}

// PeekRemainingBytes copies all remaining bytes without advancing.
func (r *DataReader) PeekRemainingBytes() []byte {
	if r.Available() == 0 {
		return []byte{}
	}
	return append([]byte(nil), r.data[r.pos:]...)
}

// PeekByte returns the next byte without advancing.
func (r *DataReader) PeekByte() (byte, error) {
	if r.Available() < 1 {
		return 0, errors.New("litenetlib: not enough data")
	}
	return r.data[r.pos], nil
}

// PeekSByte returns the next signed byte without advancing.
func (r *DataReader) PeekSByte() (int8, error) {
	b, err := r.PeekByte()
	return int8(b), err
}

// PeekString reads a small string without advancing.
func (r *DataReader) PeekString() (string, error) {
	return r.PeekStringMax(0)
}

// PeekStringMax reads a max-length small string without advancing.
func (r *DataReader) PeekStringMax(maxLength int) (string, error) {
	if r.Available() < 2 {
		return "", errors.New("litenetlib: not enough data")
	}
	n := int(binary.LittleEndian.Uint16(r.data[r.pos:]))
	if n == 0 {
		return "", nil
	}
	if r.Available() < 2+n-1 {
		return "", errors.New("litenetlib: not enough data")
	}
	b := r.data[r.pos+2 : r.pos+2+n-1]
	return decodeUTF8String(b, maxLength)
}

// TryGetString reads a small string if a full value is available.
func (r *DataReader) TryGetString() (string, bool, error) {
	return r.TryGetStringMax(0)
}

// TryGetStringMax reads a max-length small string if a full value is available.
func (r *DataReader) TryGetStringMax(maxLength int) (string, bool, error) {
	if r.Available() < 2 {
		return "", false, nil
	}
	n := int(binary.LittleEndian.Uint16(r.data[r.pos:]))
	actualSize := 0
	if n != 0 {
		actualSize = n - 1
	}
	if r.Available() < 2+actualSize {
		return "", false, nil
	}
	if n == 0 {
		r.pos += 2
		return "", true, nil
	}
	r.pos += 2
	value, err := r.readStringBytes(actualSize, maxLength, true)
	if err != nil {
		return "", false, err
	}
	return value, true, nil
}

// TryGetBytesWithLength reads a full length-prefixed byte payload if available.
func (r *DataReader) TryGetBytesWithLength() ([]byte, bool) {
	if r.Available() < 2 {
		return nil, false
	}
	n := int(binary.LittleEndian.Uint16(r.data[r.pos:]))
	if r.Available() < 2+n {
		return nil, false
	}
	r.pos += 2
	b, _ := r.ReadBytes(n)
	return append([]byte(nil), b...), true
}
