package selector

import (
	"bytes"
	"encoding/binary"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/ShellMonster/anansi-spider/internal/strutil"
	"golang.org/x/net/html/charset"
	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/charmap"
	"golang.org/x/text/encoding/htmlindex"
	"golang.org/x/text/encoding/japanese"
	"golang.org/x/text/encoding/korean"
	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/encoding/traditionalchinese"
	"golang.org/x/text/encoding/unicode"
	"golang.org/x/text/transform"
)

// DefaultMaxDecodeBytes bounds decoded UTF-8 output to prevent unbounded memory growth.
const DefaultMaxDecodeBytes int64 = 64 << 20 // 64 MiB

var (
	utf8BOM    = []byte{0xEF, 0xBB, 0xBF}
	utf16BEBOM = []byte{0xFE, 0xFF}
	utf16LEBOM = []byte{0xFF, 0xFE}
	utf8NBSP   = []byte{0xC2, 0xA0}
)

type decodeConfig struct {
	explicitEncoding  string
	stripControlChars bool
	normalizeNBSP     bool
	maxDecodeBytes    int64
}

// decodeBytes resolves the character encoding using WHATWG/browser precedence:
//  1. Explicit override (WithEncoding)
//  2. HTTP Content-Type header charset
//  3. BOM (UTF-8 / UTF-16BE / UTF-16LE)
//  4. HTML <meta charset> / <meta http-equiv="content-type"> (or XML encoding decl;
//     UTF-16 labels in ASCII <meta> map to UTF-8 per WHATWG HTML §13.2.3.3)
//  5. Valid UTF-8 / CJK heuristic / x/net/html/charset.DetermineEncoding sniff
//  6. UTF-8 fallback
//
// When raw is already valid UTF-8 without BOM, invalid control bytes, or U+00A0
// (when normalizeNBSP is enabled), decoded aliases raw with zero allocations.
func decodeBytes(raw []byte, contentType string, cfg decodeConfig) (decoded []byte, encName string, err error) {
	maxBytes := cfg.maxDecodeBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxDecodeBytes
	}

	if len(raw) == 0 {
		if cfg.explicitEncoding != "" {
			if _, name, ok := lookupEncoding(cfg.explicitEncoding); ok {
				return nil, name, nil
			}
		}
		return nil, "utf-8", nil
	}

	enc, name := detectEncoding(raw, contentType, cfg.explicitEncoding)
	if enc == nil {
		enc = unicode.UTF8
		name = "utf-8"
	}

	if name == "utf-8" && enc == unicode.UTF8 {
		src := raw
		if bytes.HasPrefix(src, utf8BOM) {
			src = src[len(utf8BOM):]
		}
		if int64(len(src)) > maxBytes {
			src = strutil.TrimIncompleteUTF8(src[:maxBytes])
		}
		if utf8.Valid(src) {
			decoded = src
		} else {
			// Replace invalid UTF-8 sequences safely via bounded reader.
			decoded, err = decodeWithTransform(src, unicode.UTF8.NewDecoder(), maxBytes)
			if err != nil {
				return nil, name, err
			}
			decoded = strutil.TrimIncompleteUTF8(decoded)
		}
	} else {
		// Strip matching BOM before decoding if using explicit-endian UTF-16 or UTF-8 variants.
		// Generic "utf-16" uses unicode.UseBOM, which inspects and consumes FE FF or FF FE.
		src := raw
		switch {
		case name == "utf-16be" && bytes.HasPrefix(src, utf16BEBOM):
			src = src[len(utf16BEBOM):]
		case name == "utf-16le" && bytes.HasPrefix(src, utf16LEBOM):
			src = src[len(utf16LEBOM):]
		case bytes.HasPrefix(src, utf8BOM) && (name == "utf-8" || name == "utf8"):
			src = src[len(utf8BOM):]
		}
		decoded, err = decodeWithTransform(src, enc.NewDecoder(), maxBytes)
		if err != nil {
			return nil, name, err
		}
		// Trim any trailing incomplete UTF-8 sequence from maxBytes capping
		// BEFORE stripping a leading UTF-8 BOM so a 3-byte BOM strip cannot
		// drop len(decoded) below maxBytes and mask mid-rune truncation.
		if int64(len(decoded)) >= maxBytes {
			decoded = strutil.TrimIncompleteUTF8(decoded)
		}
		if bytes.HasPrefix(decoded, utf8BOM) {
			decoded = decoded[len(utf8BOM):]
		}
	}

	if cfg.stripControlChars {
		decoded = stripInvalidControlChars(decoded)
	}
	if cfg.normalizeNBSP {
		decoded = normalizeNBSPBytes(decoded)
	}
	return decoded, name, nil
}

// detectEncoding implements the 5-level encoding detection priority.
func detectEncoding(raw []byte, contentType string, explicit string) (encoding.Encoding, string) {
	// 1. Explicit override (WithEncoding).
	if explicit != "" {
		if enc, name, ok := lookupEncoding(explicit); ok {
			return enc, name
		}
	}

	// 2. HTTP Content-Type header charset.
	if contentType != "" {
		if cs := parseContentTypeCharset(contentType); cs != "" {
			if enc, name, ok := lookupEncoding(cs); ok {
				return enc, name
			}
		}
	}

	// 3. BOM detection (takes precedence over <meta charset> per WHATWG HTML §13.2.3.3).
	if bytes.HasPrefix(raw, utf8BOM) {
		return unicode.UTF8, "utf-8"
	}
	if bytes.HasPrefix(raw, utf16BEBOM) {
		return unicode.UTF16(unicode.BigEndian, unicode.IgnoreBOM), "utf-16be"
	}
	if bytes.HasPrefix(raw, utf16LEBOM) {
		return unicode.UTF16(unicode.LittleEndian, unicode.IgnoreBOM), "utf-16le"
	}

	// 4. HTML <meta charset> / <meta http-equiv="content-type"> (or XML decl).
	if enc, name, ok := sniffMetaCharset(raw); ok {
		return enc, name
	}

	// 5a. Fast path: valid UTF-8 (including pure ASCII).
	if utf8.Valid(raw) {
		return unicode.UTF8, "utf-8"
	}

	sample := raw
	atEOF := true
	if len(sample) > heuristicSniffLimit {
		sample = raw[:heuristicSniffLimit]
		atEOF = false
	}

	// 4c. CJK legacy encoding heuristic sniff (GB18030/GBK, Big5, Shift-JIS)
	// for pages without HTTP Content-Type charset or <meta> declaration.
	if enc, name, ok := sniffCJKEncoding(sample, atEOF); ok {
		return enc, name
	}

	// 4d. Fallback to x/net/html/charset.DetermineEncoding sniff.
	if enc, name, _ := charset.DetermineEncoding(sample, ""); enc != nil {
		if resolved, canon, ok := lookupEncoding(name); ok {
			return resolved, canon
		}
		return enc, strings.ToLower(name)
	}

	// 5. UTF-8 fallback.
	return unicode.UTF8, "utf-8"
}

// lookupEncoding resolves common charset aliases (including CJK and legacy Western encodings)
// to an encoding.Encoding and canonical lowercase name.
func lookupEncoding(label string) (encoding.Encoding, string, bool) {
	norm := strings.ToLower(strings.TrimSpace(label))
	norm = strings.Trim(norm, `"'`)
	if norm == "" {
		return nil, "", false
	}

	switch norm {
	case "utf-8", "utf8", "unicode-1-1-utf-8":
		return unicode.UTF8, "utf-8", true
	case "gb18030":
		return simplifiedchinese.GB18030, "gb18030", true
	case "gbk", "x-gbk", "cp936", "ms936", "windows-936", "chinese":
		// WHATWG mandates GB18030 decoder for GBK (strict superset).
		return simplifiedchinese.GB18030, "gbk", true
	case "gb2312", "gb_2312", "gb_2312-80", "csgb2312", "iso-ir-58", "hz-gb-2312":
		// Use GB18030 decoder (strict superset of GB2312/GBK) while reporting canonical label.
		return simplifiedchinese.GB18030, "gb2312", true
	case "big5", "big5-hkscs", "cn-big5", "csbig5", "x-x-big5", "cp950":
		return traditionalchinese.Big5, "big5", true
	case "shift_jis", "shift-jis", "sjis", "x-sjis", "ms_kanji", "csshiftjis", "ms932", "cp932", "windows-31j":
		return japanese.ShiftJIS, "shift_jis", true
	case "euc-jp", "x-euc-jp", "cseucpkdfmtjapanese":
		return japanese.EUCJP, "euc-jp", true
	case "euc-kr", "cseuckr", "ks_c_5601-1987", "ksc5601", "cp949", "windows-949":
		return korean.EUCKR, "euc-kr", true
	case "iso-8859-1", "iso_8859-1", "latin1", "l1", "iso8859-1", "iso88591", "us-ascii", "ascii":
		// Per WHATWG Encoding Standard, iso-8859-1 maps to windows-1252 decoder.
		return charmap.Windows1252, "iso-8859-1", true
	case "windows-1252", "cp1252", "x-cp1252":
		return charmap.Windows1252, "windows-1252", true
	case "utf-16be":
		return unicode.UTF16(unicode.BigEndian, unicode.IgnoreBOM), "utf-16be", true
	case "utf-16le":
		return unicode.UTF16(unicode.LittleEndian, unicode.IgnoreBOM), "utf-16le", true
	case "utf-16", "utf16":
		return unicode.UTF16(unicode.LittleEndian, unicode.UseBOM), "utf-16", true
	}

	enc, err := htmlindex.Get(norm)
	if err != nil || enc == nil {
		return nil, "", false
	}
	canon, err := htmlindex.Name(enc)
	if err != nil || canon == "" {
		canon = norm
	}
	return enc, strings.ToLower(canon), true
}

// decodeWithTransform decodes src using t into a bounded byte slice (at most maxBytes).
func decodeWithTransform(src []byte, t transform.Transformer, maxBytes int64) ([]byte, error) {
	tr := transform.NewReader(bytes.NewReader(src), t)
	return readBounded(tr, maxBytes)
}

// readBounded reads up to maxBytes from r using io.LimitReader (never unguarded io.ReadAll).
func readBounded(r io.Reader, maxBytes int64) ([]byte, error) {
	var buf bytes.Buffer
	_, err := io.Copy(&buf, io.LimitReader(r, maxBytes))
	if err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// stripInvalidControlChars removes NUL (\x00) and invalid XML/HTML C0 control
// bytes (0x01-0x08, 0x0B, 0x0C, 0x0E-0x1F) while keeping \t, \n, \r.
// Uses an 8-byte SWAR scan and returns b unchanged with zero allocations when
// no invalid bytes are present.
func stripInvalidControlChars(b []byte) []byte {
	firstInvalid := findInvalidControlByte(b)
	if firstInvalid < 0 {
		return b
	}
	out := make([]byte, firstInvalid, len(b)-1)
	copy(out, b[:firstInvalid])
	for i := firstInvalid + 1; i < len(b); i++ {
		if !isInvalidControlByte(b[i]) {
			out = append(out, b[i])
		}
	}
	return out
}

// findInvalidControlByte scans b in 8-byte SWAR chunks for any byte < 0x20
// (with zero inter-byte carry across all 256 byte values), returning the index
// of the first invalid control byte or -1 if b is clean.
func findInvalidControlByte(b []byte) int {
	const (
		maskLo7 = uint64(0x7F7F7F7F7F7F7F7F)
		add60   = uint64(0x6060606060606060)
		maskHi1 = uint64(0x8080808080808080)
	)
	i := 0
	for n := len(b); i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		// Bit 7 of a lane is 1 iff that byte is in [0x00, 0x1F]:
		//   c in [0x00,0x1F]: ^w bit7=1, (c&0x7F)+0x60 in [0x60,0x7F] -> bit7=0 -> ^(..)=1 => 1
		//   c in [0x20,0x7F]: ^w bit7=1, (c&0x7F)+0x60 in [0x80,0xDF] -> bit7=1 -> ^(..)=0 => 0
		//   c in [0x80,0xFF]: ^w bit7=0, (c&0x7F)+0x60 in [0x60,0xDF] (no carry)          => 0
		if (^w)&(^((w&maskLo7)+add60))&maskHi1 != 0 {
			for j := i; j < i+8; j++ {
				if isInvalidControlByte(b[j]) {
					return j
				}
			}
		}
	}
	for ; i < len(b); i++ {
		if isInvalidControlByte(b[i]) {
			return i
		}
	}
	return -1
}

func isInvalidControlByte(c byte) bool {
	if c >= 0x20 {
		return false
	}
	return c != '\t' && c != '\n' && c != '\r'
}

// normalizeNBSPBytes normalizes actual U+00A0 non-breaking space code points
// in decoded UTF-8 bytes without mutating literal HTML entities (&nbsp;, &#160;)
// inside JSON strings, <script> blocks, or HTML attributes. Returns b unchanged
// with zero allocations when no U+00A0 sequence is present.
func normalizeNBSPBytes(b []byte) []byte {
	if bytes.Index(b, utf8NBSP) < 0 {
		return b
	}
	return bytes.ReplaceAll(b, utf8NBSP, []byte{' '})
}
