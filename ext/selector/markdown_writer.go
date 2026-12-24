package selector

import (
	"bytes"
	"strings"
	"unicode/utf8"

	"github.com/ShellMonster/anansi-spider/internal/strutil"
	"golang.org/x/net/html"
)

type mdWriter struct {
	buf             []byte
	limit           int
	truncated       bool
	pendingNewlines int
	pendingSpace    bool
	started         bool
}

func newMDWriter(limit, initCap int) mdWriter {
	if limit < 0 {
		limit = 0
	}
	if initCap > limit {
		initCap = limit
	}
	return mdWriter{
		buf:   make([]byte, 0, initCap),
		limit: limit,
	}
}

func (w *mdWriter) remaining() int {
	if w.truncated || len(w.buf) >= w.limit {
		return 0
	}
	return w.limit - len(w.buf)
}

func (w *mdWriter) ensureNewlines(n int) {
	if !w.started || w.truncated {
		return
	}
	if n > 2 {
		n = 2
	}
	if n > w.pendingNewlines {
		w.pendingNewlines = n
	}
	w.pendingSpace = false
}

func (w *mdWriter) markSpace() {
	if !w.started || w.truncated || w.pendingNewlines > 0 {
		return
	}
	w.pendingSpace = true
}

func (w *mdWriter) writeLineBreak() {
	if !w.started || w.truncated {
		return
	}
	if w.pendingNewlines < 2 {
		w.pendingNewlines++
	}
	w.pendingSpace = false
}

func (w *mdWriter) flushPending() {
	if w.truncated || !w.started {
		w.pendingNewlines = 0
		w.pendingSpace = false
		return
	}
	if w.pendingNewlines > 0 {
		nl := "\n"
		if w.pendingNewlines >= 2 {
			nl = "\n\n"
		}
		w.pendingNewlines = 0
		w.pendingSpace = false
		w.writeRaw(nl)
		return
	}
	if w.pendingSpace {
		w.pendingSpace = false
		w.writeRaw(" ")
	}
}

func (w *mdWriter) writeRaw(s string) {
	if w.truncated || len(s) == 0 {
		return
	}
	rem := w.limit - len(w.buf)
	if rem <= 0 {
		w.truncated = true
		return
	}
	if len(s) > rem {
		w.buf = append(w.buf, s[:rem]...)
		w.buf = strutil.TrimIncompleteUTF8(w.buf)
		w.truncated = true
		w.started = len(w.buf) > 0
		return
	}
	w.buf = append(w.buf, s...)
	w.started = true
}

func (w *mdWriter) writeRawBlock(s string) {
	if w.truncated || len(s) == 0 {
		return
	}
	w.flushPending()
	w.writeRaw(s)
}

func (w *mdWriter) writeInlineToken(s string) {
	if w.truncated || len(s) == 0 {
		return
	}
	w.flushPending()
	w.writeRaw(s)
}

func (w *mdWriter) writeText(s string, normalizeNBSP, escapeBrackets bool) {
	if w.truncated || len(s) == 0 {
		return
	}
	i := 0
	n := len(s)
	for i < n && !w.truncated {
		if isASCIIWhitespace(s[i]) {
			for i < n && isASCIIWhitespace(s[i]) {
				i++
			}
			w.markSpace()
			continue
		}
		if normalizeNBSP && s[i] == 0xC2 && i+1 < n && s[i+1] == 0xA0 {
			i += 2
			w.markSpace()
			continue
		}
		if escapeBrackets && (s[i] == '[' || s[i] == ']') {
			w.flushPending()
			if s[i] == '[' {
				w.writeRaw(`\[`)
			} else {
				w.writeRaw(`\]`)
			}
			i++
			continue
		}
		w.flushPending()
		rem := w.remaining()
		if rem <= 0 {
			w.truncated = true
			return
		}
		start := i
		stop := min(n, start+rem+1)
		for i < stop {
			c := s[i]
			if isASCIIWhitespace(c) || (escapeBrackets && (c == '[' || c == ']')) ||
				(normalizeNBSP && c == 0xC2 && i+1 < n && s[i+1] == 0xA0) {
				break
			}
			i++
		}
		w.writeRaw(s[start:i])
	}
}

func (w *mdWriter) writeBoundedEscaped(s string, preClipped bool, escape func(string) string) {
	if w.truncated {
		return
	}
	rem := w.remaining()
	if rem <= 0 {
		w.truncated = true
		return
	}
	clipped := preClipped || len(s) > rem
	if len(s) > rem {
		s = trimUTF8String(s, rem)
	}
	if s != "" {
		w.writeRaw(escape(s))
	}
	if clipped {
		w.truncated = true
	}
}

func (w *mdWriter) finish() string {
	b := bytes.TrimRight(w.buf, " \t\n\r")
	if len(b) > w.limit {
		b = strutil.TrimIncompleteUTF8(b[:w.limit])
	}
	return string(b)
}

func formatInlineCode(code string) string {
	fenceLen := longestBacktickRun(code) + 1
	fence := strings.Repeat("`", fenceLen)
	needsPad := strings.HasPrefix(code, "`") || strings.HasSuffix(code, "`") ||
		(len(code) >= 2 && code[0] == ' ' && code[len(code)-1] == ' ' && strings.TrimSpace(code) != "")
	if needsPad {
		return fence + " " + code + " " + fence
	}
	return fence + code + fence
}

func longestBacktickRun(s string) int {
	best, cur := 0, 0
	for i := 0; i < len(s); i++ {
		if s[i] == '`' {
			cur++
			if cur > best {
				best = cur
			}
		} else {
			cur = 0
		}
	}
	return best
}

func nodeBoundarySpaces(n *html.Node) (lead, trail bool) {
	if n.FirstChild != nil && n.FirstChild.Type == html.TextNode && len(n.FirstChild.Data) > 0 {
		lead = isASCIIWhitespace(n.FirstChild.Data[0])
	}
	if n.LastChild != nil && n.LastChild.Type == html.TextNode && len(n.LastChild.Data) > 0 {
		trail = isASCIIWhitespace(n.LastChild.Data[len(n.LastChild.Data)-1])
	}
	return lead, trail
}

func collapseSingleLine(s string) string {
	return collapseASCIIWhitespace(s)
}

func collapseNewlinesToSpace(s string) string {
	if !strings.ContainsAny(s, "\r\n") {
		return s
	}
	s = strings.ReplaceAll(s, "\r\n", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	return strings.ReplaceAll(s, "\r", " ")
}

func escapeMarkdownBrackets(s string) string {
	if !strings.ContainsAny(s, "[]") {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + 4)
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '[', ']':
			b.WriteByte('\\')
			b.WriteByte(s[i])
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

func escapeMarkdownLinkDest(s string) string {
	if !strings.ContainsAny(s, " ()<>") {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + 8)
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case ' ':
			b.WriteString("%20")
		case '(':
			b.WriteString("%28")
		case ')':
			b.WriteString("%29")
		case '<':
			b.WriteString("%3C")
		case '>':
			b.WriteString("%3E")
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

func isASCIIWhitespace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f'
}

// trimUTF8String truncates s to at most maxBytes on a valid UTF-8 rune
// boundary using strutil.TrimIncompleteUTF8 without heap allocation.
func trimUTF8String(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	s = s[:maxBytes]
	tailStart := max(0, len(s)-utf8.UTFMax)
	var tail [utf8.UTFMax]byte
	n := copy(tail[:], s[tailStart:])
	kept := len(strutil.TrimIncompleteUTF8(tail[:n]))
	return s[:tailStart+kept]
}

// collapseBoundedText collapses whitespace (and NBSP when enabled) into single
// spaces while stopping strictly within limit bytes on a valid UTF-8 boundary.
func collapseBoundedText(raw string, limit int, normalizeNBSP bool) (string, bool) {
	if raw == "" || limit <= 0 {
		return "", raw != "" && limit <= 0
	}
	var b strings.Builder
	b.Grow(min(len(raw), limit))
	inSpace := true
	n := len(raw)
	for i := 0; i < n; {
		c := raw[i]
		if isASCIIWhitespace(c) {
			inSpace = true
			i++
			continue
		}
		if normalizeNBSP && c == 0xC2 && i+1 < n && raw[i+1] == 0xA0 {
			inSpace = true
			i += 2
			continue
		}
		needSpace := inSpace && b.Len() > 0
		rem := limit - b.Len()
		if needSpace {
			rem--
		}
		if rem <= 0 {
			return b.String(), true
		}
		inSpace = false
		start := i
		stop := min(n, start+rem+1)
		for i < stop {
			ch := raw[i]
			if isASCIIWhitespace(ch) || (normalizeNBSP && ch == 0xC2 && i+1 < n && raw[i+1] == 0xA0) {
				break
			}
			i++
		}
		chunk := raw[start:i]
		if len(chunk) > rem {
			trimmed := trimUTF8String(chunk, rem)
			if trimmed != "" {
				if needSpace {
					b.WriteByte(' ')
				}
				b.WriteString(trimmed)
			}
			return b.String(), true
		}
		if needSpace {
			b.WriteByte(' ')
		}
		b.WriteString(chunk)
	}
	return b.String(), false
}
