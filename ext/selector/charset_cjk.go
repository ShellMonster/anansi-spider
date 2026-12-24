package selector

import (
	"unicode/utf8"

	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/japanese"
	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/encoding/traditionalchinese"
	"golang.org/x/text/transform"
)

type cjkCandidate struct {
	name string
	enc  encoding.Encoding
}

var cjkCandidates = []cjkCandidate{
	{name: "gb18030", enc: simplifiedchinese.GB18030},
	{name: "big5", enc: traditionalchinese.Big5},
	{name: "shift_jis", enc: japanese.ShiftJIS},
}

// decodeForSniff decodes a sniff sample using t.Transform with explicit atEOF.
// When atEOF is false (sample was truncated at heuristicSniffLimit), an
// incomplete multi-byte sequence at the tail returns transform.ErrShortSrc and
// is cleanly ignored instead of producing utf8.RuneError, while genuine
// mid-stream invalid byte sequences still emit utf8.RuneError.
func decodeForSniff(sample []byte, t transform.Transformer, atEOF bool) ([]byte, error) {
	dst := make([]byte, len(sample)*4+64)
	nDst, nSrc, err := t.Transform(dst, sample, atEOF)
	if err == nil || err == transform.ErrShortSrc {
		return dst[:nDst], nil
	}
	if err != transform.ErrShortDst {
		return nil, err
	}
	out := make([]byte, 0, len(dst)*2)
	out = append(out, dst[:nDst]...)
	src := sample[nSrc:]
	for {
		nDst, nSrc, err = t.Transform(dst, src, atEOF)
		if nDst > 0 {
			out = append(out, dst[:nDst]...)
		}
		src = src[nSrc:]
		switch err {
		case nil, transform.ErrShortSrc:
			return out, nil
		case transform.ErrShortDst:
			if nDst == 0 && nSrc == 0 {
				dst = make([]byte, len(dst)*2)
			}
		default:
			return nil, err
		}
	}
}

// sniffCJKEncoding heuristically distinguishes GB18030/GBK, Big5, and Shift-JIS
// for non-UTF-8 byte streams lacking headers or <meta> charset declarations.
func sniffCJKEncoding(sample []byte, atEOF bool) (encoding.Encoding, string, bool) {
	if len(sample) == 0 {
		return nil, "", false
	}

	var (
		bestEnc   encoding.Encoding
		bestName  string
		bestScore int
	)

	gbCommonPairs := countGBCommonPairs(sample)
	gb4ByteSeqs := countGB18030FourByte(sample)
	big5CommonPairs := countBig5CommonPairs(sample)

	for _, cand := range cjkCandidates {
		decoded, err := decodeForSniff(sample, cand.enc.NewDecoder(), atEOF)
		if err != nil || len(decoded) == 0 {
			continue
		}

		var (
			replacements  int
			nonASCII      int
			cjk           int
			kana          int
			halfWidthKana int
			cjkPunct      int
			badControl    int
			otherHigh     int
		)

		for _, r := range string(decoded) {
			if r == utf8.RuneError {
				replacements++
				continue
			}
			if r < 0x80 {
				continue
			}
			nonASCII++
			switch {
			case (r >= 0x4E00 && r <= 0x9FFF) || (r >= 0x3400 && r <= 0x4DBF) || (r >= 0x20000 && r <= 0x2FA1F):
				cjk++
			case (r >= 0x3040 && r <= 0x309F) || (r >= 0x30A0 && r <= 0x30FF):
				kana++
			case r >= 0xFF61 && r <= 0xFF9F:
				// Single-byte Shift-JIS half-width katakana (0xA1-0xDF) overlaps heavily
				// with GBK/GB2312/Big5 high bytes; never treat it as a positive kana signal.
				halfWidthKana++
			case (r >= 0x3000 && r <= 0x303F) || (r >= 0xFF00 && r <= 0xFFEF):
				cjkPunct++
			case r >= 0x80 && r <= 0x9F:
				badControl++
			default:
				otherHigh++
			}
		}

		// Require zero decode errors and actual CJK/Kana content.
		if replacements > 0 || (cjk+kana+cjkPunct) == 0 || badControl > 0 {
			continue
		}
		// Reject if mostly non-CJK high codepoints (or single-byte half-width katakana noise).
		if (otherHigh + halfWidthKana) > (cjk + kana + cjkPunct) {
			continue
		}

		score := cjk*3 + cjkPunct*2
		switch cand.name {
		case "shift_jis":
			// Kana is a strong signal for Shift-JIS.
			score += kana * 8
		case "gb18030":
			score += gbCommonPairs*2 + gb4ByteSeqs*10
		case "big5":
			score += big5CommonPairs * 2
		}

		if score > bestScore {
			bestScore = score
			bestEnc = cand.enc
			bestName = cand.name
		}
	}

	if bestEnc == nil {
		return nil, "", false
	}
	return bestEnc, bestName, true
}

// countGBCommonPairs counts byte pairs in the GB2312 Level-1/2 frequent range (0xB0-0xF7, 0xA1-0xFE).
func countGBCommonPairs(b []byte) int {
	n := 0
	for i := 0; i < len(b); i++ {
		if b[i] < 0x80 {
			continue
		}
		if i+1 < len(b) && b[i] >= 0xB0 && b[i] <= 0xF7 && b[i+1] >= 0xA1 && b[i+1] <= 0xFE {
			n++
			i++
		} else if i+1 < len(b) {
			i++
		}
	}
	return n
}

// countGB18030FourByte counts valid GB18030 4-byte sequences ([0x81-0xFE][0x30-0x39][0x81-0xFE][0x30-0x39]).
func countGB18030FourByte(b []byte) int {
	n := 0
	for i := 0; i+3 < len(b); i++ {
		if b[i] >= 0x81 && b[i] <= 0xFE &&
			b[i+1] >= 0x30 && b[i+1] <= 0x39 &&
			b[i+2] >= 0x81 && b[i+2] <= 0xFE &&
			b[i+3] >= 0x30 && b[i+3] <= 0x39 {
			n++
			i += 3
		}
	}
	return n
}

// countBig5CommonPairs counts byte pairs in the Big5 common character range (0xA4-0xC6, 0x40-0x7E|0xA1-0xFE).
func countBig5CommonPairs(b []byte) int {
	n := 0
	for i := 0; i < len(b); i++ {
		if b[i] < 0x80 {
			continue
		}
		if i+1 < len(b) && b[i] >= 0xA4 && b[i] <= 0xC6 &&
			((b[i+1] >= 0x40 && b[i+1] <= 0x7E) || (b[i+1] >= 0xA1 && b[i+1] <= 0xFE)) {
			n++
			i++
		} else if i+1 < len(b) {
			i++
		}
	}
	return n
}
