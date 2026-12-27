package h2

import (
	"errors"
	"fmt"
	"sync"
)

// Field is an HTTP/2 header field.
type Field struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// staticTable is the HPACK static table (RFC 7541 Appendix A), 1-based.
var staticTable = [...]Field{
	{Name: "", Value: ""}, // index 0 unused
	{Name: ":authority", Value: ""},
	{Name: ":method", Value: "GET"},
	{Name: ":method", Value: "POST"},
	{Name: ":path", Value: "/"},
	{Name: ":path", Value: "/index.html"},
	{Name: ":scheme", Value: "http"},
	{Name: ":scheme", Value: "https"},
	{Name: ":status", Value: "200"},
	{Name: ":status", Value: "204"},
	{Name: ":status", Value: "206"},
	{Name: ":status", Value: "304"},
	{Name: ":status", Value: "400"},
	{Name: ":status", Value: "404"},
	{Name: ":status", Value: "500"},
	{Name: "accept-charset", Value: ""},
	{Name: "accept-encoding", Value: "gzip, deflate"},
	{Name: "accept-language", Value: ""},
	{Name: "accept-ranges", Value: ""},
	{Name: "accept", Value: ""},
	{Name: "access-control-allow-origin", Value: ""},
	{Name: "age", Value: ""},
	{Name: "allow", Value: ""},
	{Name: "authorization", Value: ""},
	{Name: "cache-control", Value: ""},
	{Name: "content-disposition", Value: ""},
	{Name: "content-encoding", Value: ""},
	{Name: "content-language", Value: ""},
	{Name: "content-length", Value: ""},
	{Name: "content-location", Value: ""},
	{Name: "content-range", Value: ""},
	{Name: "content-type", Value: ""},
	{Name: "cookie", Value: ""},
	{Name: "date", Value: ""},
	{Name: "etag", Value: ""},
	{Name: "expect", Value: ""},
	{Name: "expires", Value: ""},
	{Name: "from", Value: ""},
	{Name: "host", Value: ""},
	{Name: "if-match", Value: ""},
	{Name: "if-modified-since", Value: ""},
	{Name: "if-none-match", Value: ""},
	{Name: "if-range", Value: ""},
	{Name: "if-unmodified-since", Value: ""},
	{Name: "last-modified", Value: ""},
	{Name: "link", Value: ""},
	{Name: "location", Value: ""},
	{Name: "max-forwards", Value: ""},
	{Name: "proxy-authenticate", Value: ""},
	{Name: "proxy-authorization", Value: ""},
	{Name: "range", Value: ""},
	{Name: "referer", Value: ""},
	{Name: "refresh", Value: ""},
	{Name: "retry-after", Value: ""},
	{Name: "server", Value: ""},
	{Name: "set-cookie", Value: ""},
	{Name: "strict-transport-security", Value: ""},
	{Name: "transfer-encoding", Value: ""},
	{Name: "user-agent", Value: ""},
	{Name: "vary", Value: ""},
	{Name: "via", Value: ""},
	{Name: "www-authenticate", Value: ""},
}

const hpackStaticTableLen = 61

// RFC 7541 Appendix B Huffman code lengths for symbols 0..255.
var huffmanCodeLen = [256]uint8{
	13, 23, 28, 28, 28, 28, 28, 28, 28, 24, 30, 28, 28, 30, 28, 28,
	28, 28, 28, 28, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 28,
	6, 10, 10, 12, 13, 6, 8, 11, 10, 10, 8, 11, 8, 6, 6, 6,
	5, 5, 5, 6, 6, 6, 6, 6, 6, 6, 7, 8, 15, 6, 12, 10,
	13, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7,
	7, 7, 7, 7, 7, 7, 7, 7, 8, 7, 8, 13, 19, 13, 14, 6,
	15, 5, 6, 5, 6, 5, 6, 6, 6, 5, 7, 7, 6, 6, 6, 5,
	6, 7, 6, 5, 5, 6, 7, 7, 7, 7, 7, 15, 11, 14, 13, 28,
	20, 22, 20, 20, 22, 22, 22, 23, 22, 23, 23, 23, 23, 23, 24, 23,
	24, 24, 22, 23, 24, 23, 23, 23, 23, 21, 22, 23, 22, 23, 23, 24,
	22, 21, 20, 22, 22, 23, 23, 21, 23, 22, 22, 24, 21, 22, 23, 23,
	21, 21, 22, 21, 23, 22, 23, 23, 20, 22, 22, 22, 23, 22, 22, 23,
	26, 26, 20, 19, 22, 23, 22, 25, 26, 26, 26, 27, 27, 26, 24, 25,
	19, 21, 26, 27, 27, 26, 27, 24, 21, 21, 26, 26, 28, 27, 27, 27,
	20, 24, 20, 21, 22, 21, 21, 23, 22, 22, 25, 25, 24, 24, 26, 23,
	26, 27, 26, 26, 27, 27, 27, 27, 27, 28, 27, 27, 27, 27, 27, 26,
}

// RFC 7541 Appendix B Huffman codes for symbols 0..255.
var huffmanCodes = [256]uint32{
	0x1ff8,
	0x7fffd8,
	0xfffffe2,
	0xfffffe3,
	0xfffffe4,
	0xfffffe5,
	0xfffffe6,
	0xfffffe7,
	0xfffffe8,
	0xffffea,
	0x3ffffffc,
	0xfffffe9,
	0xfffffea,
	0x3ffffffd,
	0xfffffeb,
	0xfffffec,
	0xfffffed,
	0xfffffee,
	0xfffffef,
	0xffffff0,
	0xffffff1,
	0xffffff2,
	0x3ffffffe,
	0xffffff3,
	0xffffff4,
	0xffffff5,
	0xffffff6,
	0xffffff7,
	0xffffff8,
	0xffffff9,
	0xffffffa,
	0xffffffb,
	0x14,
	0x3f8,
	0x3f9,
	0xffa,
	0x1ff9,
	0x15,
	0xf8,
	0x7fa,
	0x3fa,
	0x3fb,
	0xf9,
	0x7fb,
	0xfa,
	0x16,
	0x17,
	0x18,
	0x0,
	0x1,
	0x2,
	0x19,
	0x1a,
	0x1b,
	0x1c,
	0x1d,
	0x1e,
	0x1f,
	0x5c,
	0xfb,
	0x7ffc,
	0x20,
	0xffb,
	0x3fc,
	0x1ffa,
	0x21,
	0x5d,
	0x5e,
	0x5f,
	0x60,
	0x61,
	0x62,
	0x63,
	0x64,
	0x65,
	0x66,
	0x67,
	0x68,
	0x69,
	0x6a,
	0x6b,
	0x6c,
	0x6d,
	0x6e,
	0x6f,
	0x70,
	0x71,
	0x72,
	0xfc,
	0x73,
	0xfd,
	0x1ffb,
	0x7fff0,
	0x1ffc,
	0x3ffc,
	0x22,
	0x7ffd,
	0x3,
	0x23,
	0x4,
	0x24,
	0x5,
	0x25,
	0x26,
	0x27,
	0x6,
	0x74,
	0x75,
	0x28,
	0x29,
	0x2a,
	0x7,
	0x2b,
	0x76,
	0x2c,
	0x8,
	0x9,
	0x2d,
	0x77,
	0x78,
	0x79,
	0x7a,
	0x7b,
	0x7ffe,
	0x7fc,
	0x3ffd,
	0x1ffd,
	0xffffffc,
	0xfffe6,
	0x3fffd2,
	0xfffe7,
	0xfffe8,
	0x3fffd3,
	0x3fffd4,
	0x3fffd5,
	0x7fffd9,
	0x3fffd6,
	0x7fffda,
	0x7fffdb,
	0x7fffdc,
	0x7fffdd,
	0x7fffde,
	0xffffeb,
	0x7fffdf,
	0xffffec,
	0xffffed,
	0x3fffd7,
	0x7fffe0,
	0xffffee,
	0x7fffe1,
	0x7fffe2,
	0x7fffe3,
	0x7fffe4,
	0x1fffdc,
	0x3fffd8,
	0x7fffe5,
	0x3fffd9,
	0x7fffe6,
	0x7fffe7,
	0xffffef,
	0x3fffda,
	0x1fffdd,
	0xfffe9,
	0x3fffdb,
	0x3fffdc,
	0x7fffe8,
	0x7fffe9,
	0x1fffde,
	0x7fffea,
	0x3fffdd,
	0x3fffde,
	0xfffff0,
	0x1fffdf,
	0x3fffdf,
	0x7fffeb,
	0x7fffec,
	0x1fffe0,
	0x1fffe1,
	0x3fffe0,
	0x1fffe2,
	0x7fffed,
	0x3fffe1,
	0x7fffee,
	0x7fffef,
	0xfffea,
	0x3fffe2,
	0x3fffe3,
	0x3fffe4,
	0x7ffff0,
	0x3fffe5,
	0x3fffe6,
	0x7ffff1,
	0x3ffffe0,
	0x3ffffe1,
	0xfffeb,
	0x7fff1,
	0x3fffe7,
	0x7ffff2,
	0x3fffe8,
	0x1ffffec,
	0x3ffffe2,
	0x3ffffe3,
	0x3ffffe4,
	0x7ffffde,
	0x7ffffdf,
	0x3ffffe5,
	0xfffff1,
	0x1ffffed,
	0x7fff2,
	0x1fffe3,
	0x3ffffe6,
	0x7ffffe0,
	0x7ffffe1,
	0x3ffffe7,
	0x7ffffe2,
	0xfffff2,
	0x1fffe4,
	0x1fffe5,
	0x3ffffe8,
	0x3ffffe9,
	0xffffffd,
	0x7ffffe3,
	0x7ffffe4,
	0x7ffffe5,
	0xfffec,
	0xfffff3,
	0xfffed,
	0x1fffe6,
	0x3fffe9,
	0x1fffe7,
	0x1fffe8,
	0x7ffff3,
	0x3fffea,
	0x3fffeb,
	0x1ffffee,
	0x1ffffef,
	0xfffff4,
	0xfffff5,
	0x3ffffea,
	0x7ffff4,
	0x3ffffeb,
	0x7ffffe6,
	0x3ffffec,
	0x3ffffed,
	0x7ffffe7,
	0x7ffffe8,
	0x7ffffe9,
	0x7ffffea,
	0x7ffffeb,
	0xffffffe,
	0x7ffffec,
	0x7ffffed,
	0x7ffffee,
	0x7ffffef,
	0x7fffff0,
	0x3ffffee,
}

type huffmanNode struct {
	child [2]int32
	sym   int16
}

var (
	huffmanOnce sync.Once
	huffmanRoot []huffmanNode
)

func buildHuffmanTree() {
	// Allocate a generous node arena; 257 leaves need at most a few hundred nodes.
	nodes := make([]huffmanNode, 1, 512)
	nodes[0] = huffmanNode{child: [2]int32{-1, -1}, sym: -1}
	newNode := func() int32 {
		nodes = append(nodes, huffmanNode{child: [2]int32{-1, -1}, sym: -1})
		return int32(len(nodes) - 1)
	}
	insert := func(sym int16, code uint32, n uint8) {
		cur := int32(0)
		for i := int(n) - 1; i >= 0; i-- {
			b := (code >> uint(i)) & 1
			if nodes[cur].child[b] < 0 {
				nodes[cur].child[b] = newNode()
			}
			cur = nodes[cur].child[b]
		}
		nodes[cur].sym = sym
	}
	for i := range 256 {
		insert(int16(i), huffmanCodes[i], huffmanCodeLen[i])
	}
	// EOS symbol (256), 30 bits all ones.
	insert(256, 0x3fffffff, 30)
	huffmanRoot = nodes
}

func decodeHuffman(data []byte) (string, error) {
	huffmanOnce.Do(buildHuffmanTree)
	out := make([]byte, 0, len(data)*2)
	cur := int32(0)
	bitsSinceSym := 0
	paddingAllOnes := true
	for _, b := range data {
		for i := 7; i >= 0; i-- {
			bit := (b >> uint(i)) & 1
			cur = huffmanRoot[cur].child[bit]
			if cur < 0 {
				return "", errors.New("hpack: invalid Huffman code")
			}
			bitsSinceSym++
			if bit == 0 {
				paddingAllOnes = false
			}
			if sym := huffmanRoot[cur].sym; sym >= 0 {
				if sym == 256 {
					return "", errors.New("hpack: Huffman EOS in string")
				}
				out = append(out, byte(sym))
				cur = 0
				bitsSinceSym = 0
				paddingAllOnes = true
			}
		}
	}
	if cur != 0 && (bitsSinceSym > 7 || !paddingAllOnes) {
		return "", errors.New("hpack: invalid Huffman padding")
	}
	return string(out), nil
}

// readVarInt decodes an HPACK integer with an n-bit prefix. pos points at the
// first prefix byte and is advanced past the integer.
func readVarInt(buf []byte, pos *int, n uint8) (uint64, error) {
	if *pos >= len(buf) {
		return 0, errors.New("hpack: truncated integer")
	}
	maxPrefix := uint64(1)<<n - 1
	v := uint64(buf[*pos]) & maxPrefix
	*pos++
	if v < maxPrefix {
		return v, nil
	}
	var shift uint
	for {
		if *pos >= len(buf) {
			return 0, errors.New("hpack: truncated integer")
		}
		b := buf[*pos]
		*pos++
		if shift >= 64 || (shift == 63 && b&0x7f > 1) {
			return 0, errors.New("hpack: integer overflow")
		}
		v += uint64(b&0x7f) << shift
		shift += 7
		if b&0x80 == 0 {
			return v, nil
		}
	}
}

func readString(buf []byte, pos *int) (string, error) {
	if *pos >= len(buf) {
		return "", errors.New("hpack: truncated string")
	}
	huffman := buf[*pos]&0x80 != 0
	l, err := readVarInt(buf, pos, 7)
	if err != nil {
		return "", err
	}
	if l > uint64(len(buf)-*pos) {
		return "", errors.New("hpack: string longer than remaining block")
	}
	raw := buf[*pos : *pos+int(l)]
	*pos += int(l)
	if huffman {
		return decodeHuffman(raw)
	}
	return string(raw), nil
}

// EncodeHeaderBlock encodes fields as deterministic HPACK literals without
// indexing or Huffman coding.
func EncodeHeaderBlock(fields []Field) []byte {
	var out []byte
	for _, f := range fields {
		out = append(out, 0x00) // literal header field without indexing, new name
		out = appendString(out, f.Name)
		out = appendString(out, f.Value)
	}
	return out
}

func appendString(dst []byte, s string) []byte {
	l := uint64(len(s))
	if l < 127 {
		dst = append(dst, byte(l))
	} else {
		dst = append(dst, 127)
		l -= 127
		for l >= 128 {
			dst = append(dst, byte(l&0x7f)|0x80)
			l >>= 7
		}
		dst = append(dst, byte(l))
	}
	return append(dst, s...)
}

type dynamicTable struct {
	entries    []Field // newest first
	size       uint32
	maxSize    uint32
	maxAllowed uint32
}

func newDynamicTable() *dynamicTable {
	return &dynamicTable{maxSize: 4096, maxAllowed: 65536}
}

func entrySize(f Field) uint32 {
	return uint32(len(f.Name)) + uint32(len(f.Value)) + 32
}

func (t *dynamicTable) evict() {
	for t.size > t.maxSize && len(t.entries) > 0 {
		last := t.entries[len(t.entries)-1]
		t.entries = t.entries[:len(t.entries)-1]
		t.size -= entrySize(last)
	}
}

func (t *dynamicTable) setMax(v uint32) error {
	if v > t.maxAllowed {
		return fmt.Errorf("hpack: dynamic table size %d exceeds allowed %d", v, t.maxAllowed)
	}
	t.maxSize = v
	t.evict()
	return nil
}

func (t *dynamicTable) add(f Field) {
	sz := entrySize(f)
	if sz > t.maxSize {
		t.entries = nil
		t.size = 0
		return
	}
	t.entries = append([]Field{f}, t.entries...)
	t.size += sz
	t.evict()
}

func (t *dynamicTable) get(idx uint64) (Field, bool) {
	if idx == 0 {
		return Field{}, false
	}
	if idx <= hpackStaticTableLen {
		return staticTable[idx], true
	}
	dynIdx := idx - hpackStaticTableLen - 1
	if dynIdx >= uint64(len(t.entries)) {
		return Field{}, false
	}
	return t.entries[dynIdx], true
}

// Decoder decodes HPACK header blocks with per-connection dynamic table state.
type Decoder struct {
	dyn *dynamicTable
}

// NewDecoder creates an HPACK decoder with default dynamic table state.
func NewDecoder() *Decoder {
	return &Decoder{dyn: newDynamicTable()}
}

// DecodeBlock decodes one complete header block.
func (d *Decoder) DecodeBlock(block []byte) ([]Field, error) {
	var fields []Field
	pos := 0
	sawField := false
	for pos < len(block) {
		b := block[pos]
		switch {
		case b&0x80 != 0:
			idx, err := readVarInt(block, &pos, 7)
			if err != nil {
				return nil, err
			}
			f, ok := d.dyn.get(idx)
			if !ok {
				return nil, fmt.Errorf("hpack: indexed field %d not in table", idx)
			}
			fields = append(fields, f)
			sawField = true
		case b&0x40 != 0:
			// Literal header field with incremental indexing.
			idx, err := readVarInt(block, &pos, 6)
			if err != nil {
				return nil, err
			}
			name, err := d.nameFor(block, &pos, idx)
			if err != nil {
				return nil, err
			}
			value, err := readString(block, &pos)
			if err != nil {
				return nil, err
			}
			f := Field{Name: name, Value: value}
			fields = append(fields, f)
			d.dyn.add(f)
			sawField = true
		case b&0x20 != 0:
			if sawField {
				return nil, errors.New("hpack: dynamic table size update after header field")
			}
			v, err := readVarInt(block, &pos, 5)
			if err != nil {
				return nil, err
			}
			if err := d.dyn.setMax(uint32(v)); err != nil {
				return nil, err
			}
		default:
			// Literal header field without indexing (0000) or never indexed (0001).
			idx, err := readVarInt(block, &pos, 4)
			if err != nil {
				return nil, err
			}
			name, err := d.nameFor(block, &pos, idx)
			if err != nil {
				return nil, err
			}
			value, err := readString(block, &pos)
			if err != nil {
				return nil, err
			}
			fields = append(fields, Field{Name: name, Value: value})
			sawField = true
		}
	}
	return fields, nil
}

func (d *Decoder) nameFor(block []byte, pos *int, idx uint64) (string, error) {
	if idx == 0 {
		return readString(block, pos)
	}
	f, ok := d.dyn.get(idx)
	if !ok {
		return "", fmt.Errorf("hpack: name index %d not in table", idx)
	}
	return f.Name, nil
}
