package robots

import (
	"testing"
	"time"
)

func TestParseAndMatchRFC9309(t *testing.T) {
	raw := []byte("\xef\xbb\xbfUser-agent: *\nDisallow: /private\nAllow: /private/public$\nCrawl-delay: 1.5\nSitemap: https://example.com/sitemap.xml\n")
	p := Parse(raw, "AnansiSpider/1.0")

	if p.Allowed("/private/secret") {
		t.Fatal("expected /private/secret to be disallowed")
	}
	if !p.Allowed("/private/public") {
		t.Fatal("expected /private/public to be allowed by longer Allow rule")
	}
	if p.Allowed("/private/public/more") {
		t.Fatal("expected /private/public/more to miss $ anchor and be disallowed")
	}
	if p.CrawlDelay() != 1500*time.Millisecond {
		t.Fatalf("expected CrawlDelay 1.5s, got %v", p.CrawlDelay())
	}
	sitemaps := p.Sitemaps()
	if len(sitemaps) != 1 || sitemaps[0] != "https://example.com/sitemap.xml" {
		t.Fatalf("unexpected sitemaps: %v", sitemaps)
	}
	if DisallowAll().Allowed("/") {
		t.Fatal("expected DisallowAll policy to reject /")
	}
}
