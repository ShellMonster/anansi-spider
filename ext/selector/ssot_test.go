package selector

import (
	"testing"

	"golang.org/x/net/html"
)

func TestSSOT_HasBaseTagHintGenericStringAndBytes(t *testing.T) {
	cases := []struct {
		in   string
		want bool
	}{
		{"<base href='https://example.com'>", true},
		{"<html><head><BASE HREF='https://example.com'></head></html>", true},
		{"<base>", true},
		{"<base", true},
		{"<basefont size='3'>", false},
		{"<html><head><title>no base tag</title></head></html>", false},
		{"<bas", false},
		{"", false},
	}
	for _, tc := range cases {
		if got := hasBaseTagHint(tc.in); got != tc.want {
			t.Errorf("hasBaseTagHint(string(%q)) = %v, want %v", tc.in, got, tc.want)
		}
		if got := hasBaseTagHint([]byte(tc.in)); got != tc.want {
			t.Errorf("hasBaseTagHint([]byte(%q)) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestSSOT_ElemAttrAndNodeAttrCaseInsensitiveSVGXML(t *testing.T) {
	svgNode := &html.Node{
		Type:      html.ElementNode,
		Namespace: "svg",
		Data:      "a",
		Attr: []html.Attribute{
			{Key: "HREF", Val: "/svg-target"},
			{Key: "viewBox", Val: "0 0 100 100"},
		},
	}

	if v, ok := elemAttr(svgNode, "href"); !ok || v != "/svg-target" {
		t.Fatalf("elemAttr(svgNode, href) = (%q, %v), want (/svg-target, true)", v, ok)
	}
	if v, ok := nodeAttr(svgNode, "VIEWBOX"); !ok || v != "0 0 100 100" {
		t.Fatalf("nodeAttr(svgNode, VIEWBOX) = (%q, %v), want (0 0 100 100, true)", v, ok)
	}

	// Non-element node must be rejected by elemAttr.
	textNode := &html.Node{
		Type: html.TextNode,
		Attr: []html.Attribute{{Key: "href", Val: "/nope"}},
	}
	if _, ok := elemAttr(textNode, "href"); ok {
		t.Fatal("expected elemAttr to return false for non-ElementNode")
	}
}
