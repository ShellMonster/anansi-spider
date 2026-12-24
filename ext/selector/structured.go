package selector

import (
	"bytes"
	"encoding/json/jsontext"
	"mime"
	"net/url"
	"strings"

	"github.com/ShellMonster/anansi-spider/internal/strutil"
	"golang.org/x/net/html"
)

const (
	maxJSONLDBlocks     = 64
	maxJSONLDBlockBytes = 2 << 20 // 2 MiB per JSON-LD script block
	maxJSONLDTotalBytes = 4 << 20 // 4 MiB total across all blocks
	maxMetaMapEntries   = 512
	maxMetaValueBytes   = 16 << 10 // 16 KiB per metadata value
)

// JSONLD extracts and validates all JSON-LD payloads embedded in
// <script type="application/ld+json"> tags (including case-insensitive type
// parameters such as "application/ld+json; charset=utf-8").
//
// Empty, malformed, or oversized blocks are skipped safely, and total extracted
// blocks and bytes are bounded to protect against adversarial HTML payloads.
// Reuses the Document's lazily cached HTML DOM tree without re-parsing.
func (d *Document) JSONLD() [][]byte {
	if d == nil {
		return nil
	}
	root, err := d.domRoot()
	if err != nil || root == nil {
		return nil
	}

	var out [][]byte
	totalBytes := 0

	// Iterative pre-order traversal avoids Go call-stack overflow on deeply
	// nested adversarial HTML trees.
	stack := make([]*html.Node, 1, 32)
	stack[0] = root
	for len(stack) > 0 && len(out) < maxJSONLDBlocks && totalBytes < maxJSONLDTotalBytes {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if n.Type == html.ElementNode && n.Namespace == "" {
			if n.Data == "template" {
				continue
			}
			if n.Data == "script" {
				if typeVal, ok := nodeAttr(n, "type"); ok && isJSONLDScriptType(typeVal) {
					if payload := extractValidJSONLD(n, maxJSONLDTotalBytes-totalBytes); payload != nil {
						out = append(out, payload)
						totalBytes += len(payload)
					}
				}
				continue
			}
		}

		// Push children in reverse order so leftmost child is popped first.
		for c := n.LastChild; c != nil; c = c.PrevSibling {
			stack = append(stack, c)
		}
	}
	return out
}

// MetaMap extracts page metadata in a single DOM pass over <head> (falling back
// to the full document when <head> is absent or empty):
//   - "title" from <title>
//   - "canonical" from <link rel="canonical" href="..."> (resolved against the
//     document's effective base URL when available, rejecting unsafe schemes)
//   - lowercased keys from <meta name="..." content="..."> and
//     <meta property="..." content="..."> (e.g. "description", "og:title",
//     "og:image", "twitter:card")
//
// The first non-empty value wins per key, with <title> taking precedence over
// <meta name="title">. Reuses the Document's cached HTML DOM tree without
// re-parsing.
func (d *Document) MetaMap() map[string]string {
	out := make(map[string]string)
	if d == nil {
		return out
	}
	root, err := d.domRoot()
	if err != nil || root == nil {
		return out
	}

	dec, _ := d.decode()
	base := dec.parsedBase
	origin := dec.baseOrigin
	if base == nil {
		base = d.parsed
		origin = d.baseOrigin
	}

	scanRoot := findHeadNode(root)
	if scanRoot == nil || scanRoot.FirstChild == nil {
		scanRoot = root
	}

	hasTitleTag := false
	stack := make([]*html.Node, 1, 32)
	stack[0] = scanRoot

	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if n.Type == html.ElementNode {
			// Skip inert <template> and foreign namespaces (e.g. SVG <title>).
			if n.Namespace != "" || n.Data == "template" {
				continue
			}
			switch n.Data {
			case "title":
				if !hasTitleTag {
					if title := normalizeMetaText(collectNodeText(n, maxMetaValueBytes), d.opts.normalizeNBSP); title != "" {
						if _, exists := out["title"]; exists || len(out) < maxMetaMapEntries {
							out["title"] = title
							hasTitleTag = true
						}
					}
				}
				continue
			case "link":
				if _, exists := out["canonical"]; !exists && len(out) < maxMetaMapEntries {
					if rel, ok := nodeAttr(n, "rel"); ok && hasRelToken(rel, "canonical") {
						if href, ok := nodeAttr(n, "href"); ok {
							if resolved, ok := resolveSafeURL(href, base, origin); ok {
								out["canonical"] = truncateMetaValue(resolved)
							}
						}
					}
				}
				continue
			case "meta":
				extractMetaElement(n, d.opts.normalizeNBSP, out)
				continue
			}
		}

		for c := n.LastChild; c != nil; c = c.PrevSibling {
			stack = append(stack, c)
		}
	}
	return out
}

func extractMetaElement(n *html.Node, normalizeNBSP bool, out map[string]string) {
	content, ok := nodeAttr(n, "content")
	if !ok {
		return
	}
	if normalizeNBSP {
		content = strings.ReplaceAll(content, "\u00a0", " ")
	}
	val := truncateMetaValue(strings.TrimSpace(content))
	if val == "" {
		return
	}
	for _, attrName := range [2]string{"name", "property"} {
		rawKey, ok := nodeAttr(n, attrName)
		if !ok {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(rawKey))
		if key == "" {
			continue
		}
		if _, exists := out[key]; !exists && len(out) < maxMetaMapEntries {
			out[key] = val
		}
	}
}

func findHeadNode(root *html.Node) *html.Node {
	stack := make([]*html.Node, 1, 16)
	stack[0] = root
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if n.Type == html.ElementNode && n.Namespace == "" {
			if n.Data == "head" {
				return n
			}
			if n.Data == "body" || n.Data == "template" {
				continue
			}
		}
		for c := n.LastChild; c != nil; c = c.PrevSibling {
			stack = append(stack, c)
		}
	}
	return nil
}

func isJSONLDScriptType(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return false
	}
	if mt, _, err := mime.ParseMediaType(trimmed); err == nil {
		return mt == "application/ld+json"
	}
	if semi := strings.IndexByte(trimmed, ';'); semi >= 0 {
		trimmed = strings.TrimSpace(trimmed[:semi])
	}
	return strutil.ASCIIEqualFold(trimmed, "application/ld+json")
}

func extractValidJSONLD(scriptNode *html.Node, remainingBudget int) []byte {
	limit := min(maxJSONLDBlockBytes, remainingBudget)
	if limit <= 0 {
		return nil
	}
	var buf bytes.Buffer
	for c := scriptNode.FirstChild; c != nil; c = c.NextSibling {
		if c.Type != html.TextNode || len(c.Data) == 0 {
			continue
		}
		// Allow slight raw whitespace headroom before trimming, capped tightly
		// to prevent huge whitespace-padded blocks from allocating unboundedly.
		if buf.Len()+len(c.Data) > limit+1024 {
			trimmedChunk := strings.TrimSpace(c.Data)
			if buf.Len()+len(trimmedChunk) > limit {
				return nil
			}
		}
		buf.WriteString(c.Data)
	}
	trimmed := bytes.TrimSpace(buf.Bytes())
	if len(trimmed) == 0 || len(trimmed) > limit {
		return nil
	}
	// Strip optional leading UTF-8 BOM inside script text if present.
	trimmed = bytes.TrimPrefix(trimmed, utf8BOM)
	trimmed = bytes.TrimSpace(trimmed)
	if len(trimmed) == 0 || len(trimmed) > limit {
		return nil
	}
	if !jsontext.Value(trimmed).IsValid(jsontext.AllowDuplicateNames(true)) {
		return nil
	}
	out := make([]byte, len(trimmed))
	copy(out, trimmed)
	return out
}

func hasRelToken(relAttr, lowerTarget string) bool {
	for tok := range strings.FieldsSeq(relAttr) {
		if strutil.ASCIIEqualFold(tok, lowerTarget) {
			return true
		}
	}
	return false
}

func collectNodeText(n *html.Node, limit int) string {
	s, _ := collectNodeTextFiltered(n, limit, nil)
	return s
}

func collectNodeTextFiltered(n *html.Node, limit int, skip func(*html.Node) bool) (string, bool) {
	if limit <= 0 {
		return "", false
	}
	var b strings.Builder
	stack := make([]*html.Node, 0, 8)
	for c := n.LastChild; c != nil; c = c.PrevSibling {
		stack = append(stack, c)
	}
	truncated := false
	for len(stack) > 0 && b.Len() < limit {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur.Type == html.TextNode {
			s := cur.Data
			if rem := limit - b.Len(); len(s) > rem {
				b.WriteString(trimUTF8String(s, rem))
				truncated = true
				break
			}
			b.WriteString(s)
			continue
		}
		if cur.Type == html.ElementNode && skip != nil && skip(cur) {
			continue
		}
		for c := cur.LastChild; c != nil; c = c.PrevSibling {
			stack = append(stack, c)
		}
	}
	return b.String(), truncated
}

func normalizeMetaText(raw string, normalizeNBSP bool) string {
	if normalizeNBSP {
		raw = strings.ReplaceAll(raw, "\u00a0", " ")
	}
	return truncateMetaValue(collapseASCIIWhitespace(raw))
}

func collapseASCIIWhitespace(raw string) string {
	if raw == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(raw))
	inSpace := true
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if isASCIIWhitespace(c) {
			inSpace = true
			continue
		}
		if inSpace && b.Len() > 0 {
			b.WriteByte(' ')
		}
		inSpace = false
		b.WriteByte(c)
	}
	return b.String()
}

func truncateMetaValue(s string) string {
	return trimUTF8String(s, maxMetaValueBytes)
}

// resolveSafeURL cleans, validates against unsafe URI schemes (javascript:,
// vbscript:, data:), and resolves rawVal against base when available.
func resolveSafeURL(rawVal string, base *url.URL, baseOrigin string) (string, bool) {
	trimmed := cleanURLAttr(rawVal)
	if trimmed == "" || isUnsafeURLScheme(trimmed) {
		return "", false
	}
	resolved, ok := resolveLinkURLFast(trimmed, base, baseOrigin)
	if !ok || resolved == "" || isUnsafeURLScheme(resolved) {
		return "", false
	}
	return resolved, true
}

func isUnsafeURLScheme(s string) bool {
	// Skip leading ASCII control/space bytes so obfuscated schemes cannot bypass.
	i := 0
	for i < len(s) && s[i] <= 0x20 {
		i++
	}
	s = s[i:]
	var schemeBuf [16]byte
	n := 0
	for j := 0; j < len(s); j++ {
		c := s[j]
		if c == ':' {
			if n == 0 {
				return false
			}
			scheme := string(schemeBuf[:n])
			return scheme == "javascript" || scheme == "vbscript" || scheme == "data"
		}
		if c == '/' || c == '?' || c == '#' {
			return false
		}
		if c <= 0x20 {
			// Ignore embedded ASCII control chars/spaces inside scheme token.
			continue
		}
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if n >= len(schemeBuf) {
			return false
		}
		schemeBuf[n] = c
		n++
	}
	return false
}
