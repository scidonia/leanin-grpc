package h2

import (
	"strconv"
	"strings"
	"testing"
)

func TestReadVarIntMultiByte(t *testing.T) {
	cases := []struct {
		name string
		buf  []byte
		n    uint8
		want uint64
	}{
		{name: "rfc 5-bit 10", buf: []byte{0x0a}, n: 5, want: 10},
		{name: "rfc 5-bit 1337", buf: []byte{0x1f, 0x9a, 0x0a}, n: 5, want: 1337},
		{name: "rfc 8-bit 42", buf: []byte{0x2a}, n: 8, want: 42},
		{name: "7-bit 127", buf: []byte{0x7f, 0x00}, n: 7, want: 127},
		{name: "7-bit 128", buf: []byte{0x7f, 0x01}, n: 7, want: 128},
		{name: "7-bit 200", buf: []byte{0x7f, 0x49}, n: 7, want: 200},
		{name: "7-bit independent indexed field 130", buf: []byte{0xff, 0x03}, n: 7, want: 130},
		{name: "4-bit name index 16", buf: []byte{0x0f, 0x01}, n: 4, want: 16},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pos := 0
			got, err := readVarInt(tc.buf, &pos, tc.n)
			if err != nil {
				t.Fatalf("readVarInt: %v", err)
			}
			if got != tc.want {
				t.Errorf("readVarInt = %d, want %d", got, tc.want)
			}
			if pos != len(tc.buf) {
				t.Errorf("pos = %d, want %d", pos, len(tc.buf))
			}
		})
	}
}

func TestEncodeDecodeHeaderBlockLongValues(t *testing.T) {
	for _, n := range []int{126, 127, 128, 129, 200, 1000} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			value := strings.Repeat("v", n)
			fields := []Field{{Name: "x-long", Value: value}}
			block := EncodeHeaderBlock(fields)
			got, err := NewDecoder().DecodeBlock(block)
			if err != nil {
				t.Fatalf("DecodeBlock(len %d): %v", n, err)
			}
			if len(got) != 1 {
				t.Fatalf("decoded %d fields, want 1", len(got))
			}
			if got[0].Name != "x-long" || got[0].Value != value {
				t.Errorf("decoded field name=%q value len=%d, want x-long len=%d", got[0].Name, len(got[0].Value), n)
			}
		})
	}
}

func TestDecodeBlockMultiByteNameIndex(t *testing.T) {
	// Literal header field without indexing with name index 16 (accept-encoding)
	// encoded with the 4-bit prefix, followed by a one-byte value.
	block := []byte{0x0f, 0x01, 0x01, 'g'}
	got, err := NewDecoder().DecodeBlock(block)
	if err != nil {
		t.Fatalf("DecodeBlock: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("decoded %d fields, want 1", len(got))
	}
	if want := staticTable[16].Name; got[0].Name != want {
		t.Errorf("name = %q, want static index 16 name %q", got[0].Name, want)
	}
	if got[0].Value != "g" {
		t.Errorf("value = %q, want g", got[0].Value)
	}
}
