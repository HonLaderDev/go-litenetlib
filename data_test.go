package litenetlib

import (
	"encoding/hex"
	"errors"
	"reflect"
	"testing"
)

func TestDataWriterReader(t *testing.T) {
	w := NewDataWriter()
	w.PutByte(7)
	w.PutBool(true)
	w.PutInt(-12)
	w.PutString("hello")

	r := NewDataReader(w.Bytes())
	b, err := r.Byte()
	if err != nil || b != 7 {
		t.Fatalf("byte = %v err=%v", b, err)
	}
	bo, err := r.Bool()
	if err != nil || !bo {
		t.Fatalf("bool = %v err=%v", bo, err)
	}
	i, err := r.Int()
	if err != nil || i != -12 {
		t.Fatalf("int = %v err=%v", i, err)
	}
	s, err := r.String()
	if err != nil || s != "hello" {
		t.Fatalf("string = %q err=%v", s, err)
	}
	if !r.End() {
		t.Fatalf("reader has %d bytes left", r.Available())
	}
}

func TestBytesWithLengthMatchesLiteNetLib(t *testing.T) {
	w := NewDataWriter()
	w.PutBytesWithLength([]byte{1, 2, 3})
	w.PutBytesWithLength(nil)
	assertDataHex(t, w.Bytes(), "03000102030000")

	r := NewDataReader(w.Bytes())
	first, err := r.GetBytesWithLength()
	if err != nil {
		t.Fatal(err)
	}
	second, err := r.GetBytesWithLength()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first, []byte{1, 2, 3}) {
		t.Fatalf("first = %v", first)
	}
	if len(second) != 0 {
		t.Fatalf("second = %v", second)
	}
	if !r.End() {
		t.Fatalf("reader has %d bytes left", r.Available())
	}
}

func TestSBytesWithLengthMatchesLiteNetLib(t *testing.T) {
	w := NewDataWriter()
	w.PutSBytesWithLength([]int8{-1, 0, 2})
	w.PutSBytesWithLength(nil)
	assertDataHex(t, w.Bytes(), "0300FF00020000")

	r := NewDataReader(w.Bytes())
	first, err := r.GetSBytesWithLength()
	if err != nil {
		t.Fatal(err)
	}
	second, err := r.GetSBytesWithLength()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first, []int8{-1, 0, 2}) {
		t.Fatalf("first = %v", first)
	}
	if len(second) != 0 {
		t.Fatalf("second = %v", second)
	}
}

func TestLengthPrefixedByteReadsReturnCopies(t *testing.T) {
	w := NewDataWriter()
	w.PutBytesWithLength([]byte{1, 2, 3})
	r := NewDataReader(w.Bytes())

	got, err := r.GetBytesWithLength()
	if err != nil {
		t.Fatal(err)
	}
	got[0] = 99
	if w.Bytes()[2] != 1 {
		t.Fatalf("reader returned backing buffer; writer bytes = %v", w.Bytes())
	}
}

func TestRemainingBytesMatchLiteNetLibPositionSemantics(t *testing.T) {
	r := NewDataReader([]byte{9, 8, 7, 6})
	if _, err := r.Byte(); err != nil {
		t.Fatal(err)
	}

	peeked := r.PeekRemainingBytes()
	if !reflect.DeepEqual(peeked, []byte{8, 7, 6}) {
		t.Fatalf("peeked = %v", peeked)
	}
	if r.Position() != 1 {
		t.Fatalf("peek advanced position to %d", r.Position())
	}
	peeked[0] = 99
	if r.Bytes()[1] != 8 {
		t.Fatalf("peek returned backing buffer; reader bytes = %v", r.Bytes())
	}

	got := r.GetRemainingBytes()
	if !reflect.DeepEqual(got, []byte{8, 7, 6}) {
		t.Fatalf("remaining = %v", got)
	}
	if !r.End() {
		t.Fatalf("reader has %d bytes left", r.Available())
	}
	got[0] = 99
	if r.Bytes()[1] != 8 {
		t.Fatalf("remaining returned backing buffer; reader bytes = %v", r.Bytes())
	}
}

func TestPeekAndTryGetBytesWithLength(t *testing.T) {
	w := NewDataWriter()
	w.PutSByte(-2)
	w.PutBytesWithLength([]byte{5, 6})

	r := NewDataReader(w.Bytes())
	peeked, err := r.PeekSByte()
	if err != nil {
		t.Fatal(err)
	}
	if peeked != -2 || r.Position() != 0 {
		t.Fatalf("peeked=%d position=%d", peeked, r.Position())
	}
	gotSByte, err := r.SByte()
	if err != nil {
		t.Fatal(err)
	}
	if gotSByte != -2 {
		t.Fatalf("sbyte=%d", gotSByte)
	}

	got, ok := r.TryGetBytesWithLength()
	if !ok || !reflect.DeepEqual(got, []byte{5, 6}) {
		t.Fatalf("try bytes = %v ok=%v", got, ok)
	}
	got[0] = 99
	if w.Bytes()[3] != 5 {
		t.Fatalf("try returned backing buffer; writer bytes = %v", w.Bytes())
	}

	truncated := NewDataReader([]byte{3, 0, 1})
	before := truncated.Position()
	got, ok = truncated.TryGetBytesWithLength()
	if ok || got != nil {
		t.Fatalf("truncated try bytes = %v ok=%v", got, ok)
	}
	if truncated.Position() != before {
		t.Fatalf("failed try advanced position to %d", truncated.Position())
	}
}

func TestPutStringTooLongMatchesLiteNetLibOverflow(t *testing.T) {
	w := NewDataWriter()
	maxPayload := int(^uint16(0)) - 1
	w.PutString(string(make([]byte, maxPayload)))

	r := NewDataReader(w.Bytes())
	got, err := r.String()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != maxPayload {
		t.Fatalf("string len = %d want %d", len(got), maxPayload)
	}

	assertPanics(t, func() {
		NewDataWriter().PutString(string(make([]byte, maxPayload+1)))
	})
}

func TestPutStringMaxMatchesLiteNetLib(t *testing.T) {
	w := NewDataWriter()
	if err := w.PutStringMax("abcdef", 3); err != nil {
		t.Fatal(err)
	}
	if err := w.PutStringMax("xy", 10); err != nil {
		t.Fatal(err)
	}
	if err := w.PutStringMax("abcdef", 0); err != nil {
		t.Fatal(err)
	}
	assertDataHex(t, w.Bytes(), "0400616263030078790700616263646566")

	r := NewDataReader(w.Bytes())
	first, err := r.String()
	if err != nil {
		t.Fatal(err)
	}
	second, err := r.String()
	if err != nil {
		t.Fatal(err)
	}
	third, err := r.String()
	if err != nil {
		t.Fatal(err)
	}
	if first != "abc" || second != "xy" || third != "abcdef" {
		t.Fatalf("strings = %q %q %q", first, second, third)
	}
}

func TestPutStringMaxSurrogateTruncationMatchesLiteNetLib(t *testing.T) {
	w := NewDataWriter()
	err := w.PutStringMax("ab😀c", 3)
	if err == nil {
		t.Fatal("expected surrogate truncation error")
	}
	if w.Len() != 0 {
		t.Fatalf("writer len = %d want 0", w.Len())
	}
}

func TestLargeStringMatchesLiteNetLib(t *testing.T) {
	w := NewDataWriter()
	w.PutLargeString("hello")
	w.PutLargeString("")
	assertDataHex(t, w.Bytes(), "0500000068656C6C6F00000000")

	r := NewDataReader(w.Bytes())
	first, err := r.GetLargeString()
	if err != nil {
		t.Fatal(err)
	}
	second, err := r.GetLargeString()
	if err != nil {
		t.Fatal(err)
	}
	if first != "hello" || second != "" {
		t.Fatalf("strings = %q %q", first, second)
	}

	negative, err := NewDataReader([]byte{0xff, 0xff, 0xff, 0xff}).GetLargeString()
	if err != nil {
		t.Fatal(err)
	}
	if negative != "" {
		t.Fatalf("negative length string = %q", negative)
	}
}

func TestLargeStringRejectsInvalidUTF8LikeLiteNetLib(t *testing.T) {
	r := NewDataReader([]byte{0x01, 0x00, 0x00, 0x00, 0xff})
	_, err := r.GetLargeString()
	if err == nil {
		t.Fatal("expected invalid utf-8 error")
	}
	if r.Position() != 4 {
		t.Fatalf("position = %d want 4", r.Position())
	}
}

func TestStringMaxPeekAndTryMatchLiteNetLib(t *testing.T) {
	w := NewDataWriter()
	w.PutString("abcd")
	w.PutString("xy")

	r := NewDataReader(w.Bytes())
	peeked, err := r.PeekStringMax(3)
	if err != nil {
		t.Fatal(err)
	}
	if peeked != "" || r.Position() != 0 {
		t.Fatalf("limited peek=%q position=%d", peeked, r.Position())
	}
	peeked, err = r.PeekString()
	if err != nil {
		t.Fatal(err)
	}
	if peeked != "abcd" || r.Position() != 0 {
		t.Fatalf("peek=%q position=%d", peeked, r.Position())
	}
	got, err := r.StringMax(3)
	if err != nil {
		t.Fatal(err)
	}
	if got != "" || r.Position() != 6 {
		t.Fatalf("limited string=%q position=%d", got, r.Position())
	}
	got, ok, err := r.TryGetString()
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != "xy" || !r.End() {
		t.Fatalf("try string=%q ok=%v available=%d", got, ok, r.Available())
	}

	truncated := NewDataReader([]byte{0x04, 0x00, 'a'})
	got, ok, err = truncated.TryGetString()
	if err != nil {
		t.Fatal(err)
	}
	if ok || got != "" || truncated.Position() != 0 {
		t.Fatalf("truncated string=%q ok=%v position=%d", got, ok, truncated.Position())
	}
}

func TestStringMaxUsesUTF16CodeUnitsLikeLiteNetLib(t *testing.T) {
	w := NewDataWriter()
	w.PutString("a😀")

	r := NewDataReader(w.Bytes())
	got, err := r.StringMax(2)
	if err != nil {
		t.Fatal(err)
	}
	if got != "" {
		t.Fatalf("string max by UTF-16 code units = %q", got)
	}
	if !r.End() {
		t.Fatalf("reader has %d bytes left", r.Available())
	}
}

func TestStringRejectsInvalidUTF8LikeLiteNetLib(t *testing.T) {
	r := NewDataReader([]byte{0x02, 0x00, 0xff})
	_, err := r.String()
	if err == nil {
		t.Fatal("expected invalid utf-8 error")
	}
	if errors.Is(err, ErrParsePacket) {
		t.Fatalf("unexpected parse wrapper: %v", err)
	}
	if r.Position() != 2 {
		t.Fatalf("position = %d want 2", r.Position())
	}

	r = NewDataReader([]byte{0x02, 0x00, 0xff})
	_, ok, err := r.TryGetString()
	if err == nil {
		t.Fatal("expected invalid utf-8 error")
	}
	if ok {
		t.Fatal("invalid utf-8 try unexpectedly succeeded")
	}
	if r.Position() != 2 {
		t.Fatalf("try position = %d want 2", r.Position())
	}
}

func assertDataHex(t *testing.T, got []byte, wantHex string) {
	t.Helper()
	want, err := hex.DecodeString(wantHex)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("bytes = %X want %s", got, wantHex)
	}
}

func assertPanics(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	fn()
}
