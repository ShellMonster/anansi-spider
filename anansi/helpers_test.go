package anansi_test

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

func TestParseCookieHeader(t *testing.T) {
	t.Parallel()

	for _, empty := range []string{"", "   \t\r\n ", "Cookie:", "cookie:   ", "COOKIE:\t", ";", " ; ; ", "Cookie: ; ; "} {
		cookies, err := anansi.ParseCookieHeader(empty)
		if err != nil {
			t.Fatalf("ParseCookieHeader(%q) unexpected err: %v", empty, err)
		}
		if len(cookies) != 0 {
			t.Fatalf("ParseCookieHeader(%q) got %d cookies, want 0", empty, len(cookies))
		}
	}

	cases := []struct {
		name string
		raw  string
		want [][2]string
	}{
		{
			name: "raw pairs",
			raw:  "sid=abc123; theme=dark; lang=zh-CN",
			want: [][2]string{{"sid", "abc123"}, {"theme", "dark"}, {"lang", "zh-CN"}},
		},
		{
			name: "leading Cookie prefix mixed case",
			raw:  "  CoOkIe:  session=xyz; token=1=2=3  ",
			want: [][2]string{{"session", "xyz"}, {"token", "1=2=3"}},
		},
		{
			name: "trailing semicolon",
			raw:  "a=1; b=2;",
			want: [][2]string{{"a", "1"}, {"b", "2"}},
		},
		{
			name: "leading trailing and empty segments",
			raw:  "Cookie: ; a=1; ; b=2 ; ",
			want: [][2]string{{"a", "1"}, {"b", "2"}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := anansi.ParseCookieHeader(tc.raw)
			if err != nil {
				t.Fatalf("ParseCookieHeader(%q) error: %v", tc.raw, err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got %d cookies, want %d", len(got), len(tc.want))
			}
			for i, w := range tc.want {
				if got[i].Name != w[0] || got[i].Value != w[1] {
					t.Errorf("cookie[%d] = (%q, %q), want (%q, %q)", i, got[i].Name, got[i].Value, w[0], w[1])
				}
			}
		})
	}

	if _, err := anansi.ParseCookieHeader("bad\x00name=1"); err == nil {
		t.Fatal("expected error for invalid cookie with NUL byte")
	}
}

func TestParseCURL_DevToolsAndFlags(t *testing.T) {
	t.Parallel()

	t.Run("Chrome DevTools POSIX multiline with ANSI-C quotes", func(t *testing.T) {
		cmd := "curl 'https://api.example.com/v1/items?page=1' \\\n" +
			"  -H 'accept: application/json' \\\r\n" +
			"  -H 'x-trace: a:b:c' \\\n" +
			"  -b 'sid=abc; pref=1' \\\n" +
			"  -H 'Cookie: extra=2' \\\n" +
			"  --data-raw $'{\"name\":\"O\\'Reilly\",\"nl\":\"a\\nb\",\"hex\":\"\\x41\",\"uni\":\"\\u4e2d\",\"oct\":\"\\101\"}' \\\n" +
			"  --compressed"

		req, err := anansi.ParseCURL(cmd, anansi.WithHandler("detail"), anansi.WithTimeout(5*time.Second))
		if err != nil {
			t.Fatalf("ParseCURL error: %v", err)
		}
		if req.Method != http.MethodPost {
			t.Errorf("Method = %q, want POST", req.Method)
		}
		if req.URL != "https://api.example.com/v1/items?page=1" {
			t.Errorf("URL = %q", req.URL)
		}
		if req.Handler != "detail" || req.Timeout != 5*time.Second {
			t.Errorf("caller opts not applied: handler=%q timeout=%v", req.Handler, req.Timeout)
		}
		if got := req.Headers.Get("Accept"); got != "application/json" {
			t.Errorf("Accept = %q", got)
		}
		if got := req.Headers.Get("X-Trace"); got != "a:b:c" {
			t.Errorf("X-Trace = %q", got)
		}
		if got := req.Headers.Get("Cookie"); got != "sid=abc; pref=1; extra=2" {
			t.Errorf("Cookie = %q", got)
		}
		wantBody := "{\"name\":\"O'Reilly\",\"nl\":\"a\nb\",\"hex\":\"A\",\"uni\":\"中\",\"oct\":\"A\"}"
		if string(req.Body) != wantBody {
			t.Errorf("Body = %q, want %q", string(req.Body), wantBody)
		}
	})

	t.Run("double quotes escapes and line continuation", func(t *testing.T) {
		cmd := "curl \"https://example.com/api\" -A \"Bot \\\"1.0\\\" \\$x \\`y\\` \\\\z\" \\\n" +
			"  -e \"https://ref.example.com\" -u \"alice:s3cr3t\" -d \"a=1\\\n&b=2\""
		req, err := anansi.ParseCURL(cmd)
		if err != nil {
			t.Fatalf("ParseCURL error: %v", err)
		}
		if got := req.Headers.Get("User-Agent"); got != "Bot \"1.0\" $x `y` \\z" {
			t.Errorf("User-Agent = %q", got)
		}
		if got := req.Headers.Get("Referer"); got != "https://ref.example.com" {
			t.Errorf("Referer = %q", got)
		}
		wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("alice:s3cr3t"))
		if got := req.Headers.Get("Authorization"); got != wantAuth {
			t.Errorf("Authorization = %q, want %q", got, wantAuth)
		}
		if string(req.Body) != "a=1&b=2" {
			t.Errorf("Body = %q, want a=1&b=2", string(req.Body))
		}
	})

	t.Run("multiple data flags and --data-urlencode", func(t *testing.T) {
		cmd := `curl --url=https://example.com/submit -d 'a=1' --data-binary 'b=2' --data-ascii 'c=3' --data-urlencode 'q=hello world' --data-urlencode '=raw val' --data-urlencode 'bare val'`
		req, err := anansi.ParseCURL(cmd)
		if err != nil {
			t.Fatalf("ParseCURL error: %v", err)
		}
		if req.Method != http.MethodPost {
			t.Errorf("Method = %q, want POST", req.Method)
		}
		want := "a=1&b=2&c=3&q=hello+world&raw+val&bare+val"
		if string(req.Body) != want {
			t.Errorf("Body = %q, want %q", string(req.Body), want)
		}
	})

	t.Run("-G/--get appends data to URL query and keeps GET", func(t *testing.T) {
		req, err := anansi.ParseCURL(`curl -G https://example.com/search?lang=en#top -d 'q=spider' --data-urlencode 'tag=go lang'`)
		if err != nil {
			t.Fatalf("ParseCURL error: %v", err)
		}
		if req.Method != http.MethodGet {
			t.Errorf("Method = %q, want GET", req.Method)
		}
		if len(req.Body) != 0 {
			t.Errorf("expected empty body for -G, got %q", string(req.Body))
		}
		wantURL := "https://example.com/search?lang=en&q=spider&tag=go+lang#top"
		if req.URL != wantURL {
			t.Errorf("URL = %q, want %q", req.URL, wantURL)
		}
	})

	t.Run("HEAD, explicit -X override, and no curl prefix", func(t *testing.T) {
		reqHead, err := anansi.ParseCURL(`-I https://example.com/ping`)
		if err != nil || reqHead.Method != http.MethodHead {
			t.Fatalf("HEAD parse failed: req=%+v err=%v", reqHead, err)
		}
		reqPut, err := anansi.ParseCURL(`curl -X put -d 'x=1' https://example.com/res`)
		if err != nil || reqPut.Method != http.MethodPut {
			t.Fatalf("PUT parse failed: req=%+v err=%v", reqPut, err)
		}
		reqOverride, err := anansi.ParseCURL(`curl -X POST -H 'X-A: 1' https://example.com/res`,
			anansi.WithMethod(http.MethodPatch), anansi.WithHeader("X-B", "2"))
		if err != nil {
			t.Fatalf("override parse error: %v", err)
		}
		if reqOverride.Method != http.MethodPatch {
			t.Errorf("Method = %q, want PATCH", reqOverride.Method)
		}
		if reqOverride.Headers.Get("X-A") != "1" || reqOverride.Headers.Get("X-B") != "2" {
			t.Errorf("Headers = %v", reqOverride.Headers)
		}
	})

	t.Run("ignored flags including proxy credentials never leak", func(t *testing.T) {
		cmd := `curl -sSLikv --silent --location --insecure --http1.1 --http2 --globoff --no-buffer ` +
			`--connect-timeout 5 -m 10 -o /dev/null -x http://puser:psecret@proxy.internal:8080 ` +
			`--proxy http://puser2:psecret2@proxy2.internal:8080 https://target.example.com/ok`
		req, err := anansi.ParseCURL(cmd)
		if err != nil {
			t.Fatalf("ParseCURL error: %v", err)
		}
		if req.URL != "https://target.example.com/ok" {
			t.Fatalf("URL = %q, want target URL", req.URL)
		}
		if strings.Contains(req.URL, "psecret") || strings.Contains(req.Headers.Get("Authorization"), "psecret") {
			t.Fatal("proxy credentials leaked into request")
		}
	})

	t.Run("header delete and empty header syntax", func(t *testing.T) {
		req, err := anansi.ParseCURL(`curl -H 'X-Drop: 1' -H 'X-Drop:' -H 'X-Empty;' https://example.com/`)
		if err != nil {
			t.Fatalf("ParseCURL error: %v", err)
		}
		if _, exists := req.Headers["X-Drop"]; exists {
			t.Errorf("expected X-Drop deleted, got %v", req.Headers)
		}
		if vals, exists := req.Headers["X-Empty"]; !exists || len(vals) != 1 || vals[0] != "" {
			t.Errorf("expected X-Empty with empty value, got %v", req.Headers)
		}
	})

	t.Run("Host deduplication and HTAB allowed in header values", func(t *testing.T) {
		req, err := anansi.ParseCURL("curl -H 'Host: first.example.com' -H 'host: second.example.com:8443' -H $'X-Tab: a\\tb' https://origin.example.com/")
		if err != nil {
			t.Fatalf("ParseCURL error: %v", err)
		}
		if vals := req.Headers.Values("Host"); len(vals) != 1 || vals[0] != "second.example.com:8443" {
			t.Fatalf("Host values = %v, want [second.example.com:8443]", vals)
		}
		if got := req.Headers.Get("X-Tab"); got != "a\tb" {
			t.Fatalf("X-Tab = %q, want %q", got, "a\tb")
		}
		// Deleting Host via `-H 'Host:'` leaves no Host header.
		reqDel, err := anansi.ParseCURL(`curl -H 'Host: first.example.com' -H 'Host:' https://origin.example.com/`)
		if err != nil {
			t.Fatalf("ParseCURL Host delete error: %v", err)
		}
		if vals := reqDel.Headers.Values("Host"); len(vals) != 0 {
			t.Fatalf("expected Host deleted, got %v", vals)
		}
	})

	t.Run("-G query encoding preserves fragment and satisfies ValidateHTTPURL", func(t *testing.T) {
		req, err := anansi.ParseCURL(`curl -G 'https://example.com/s?lang=en#top' -d 'q=hello world#frag' -d 'raw="a<b>` + "`c`" + `'`)
		if err != nil {
			t.Fatalf("ParseCURL -G error: %v", err)
		}
		want := "https://example.com/s?lang=en&q=hello%20world%23frag&raw=%22a%3Cb%3E%60c%60#top"
		if req.URL != want {
			t.Fatalf("URL = %q, want %q", req.URL, want)
		}
		u, vErr := anansi.ValidateHTTPURL(req.URL)
		if vErr != nil {
			t.Fatalf("ValidateHTTPURL(%q) error: %v", req.URL, vErr)
		}
		if u.Fragment != "top" {
			t.Fatalf("Fragment = %q, want top", u.Fragment)
		}
		// --data-urlencode with newline encodes safely to %0A and passes ValidateHTTPURL.
		reqEnc, err := anansi.ParseCURL("curl -G https://example.com/s --data-urlencode $'q=line1\\nline2'")
		if err != nil {
			t.Fatalf("ParseCURL -G --data-urlencode error: %v", err)
		}
		if reqEnc.URL != "https://example.com/s?q=line1%0Aline2" {
			t.Fatalf("URL = %q", reqEnc.URL)
		}
		if _, vErr := anansi.ValidateHTTPURL(reqEnc.URL); vErr != nil {
			t.Fatalf("ValidateHTTPURL(%q) error: %v", reqEnc.URL, vErr)
		}
	})

	t.Run("all sibling proxy value flags ignore credentials in space and equals syntax", func(t *testing.T) {
		proxyFlags := []string{
			"--proxy1.0", "--preproxy", "--socks4", "--socks4a", "--socks5", "--socks5-hostname",
			"--proxy-pass", "--proxy-cacert", "--proxy-capath", "--proxy-cert", "--proxy-key",
			"--proxy-ciphers", "--proxy-tlsuser", "--proxy-tlspassword", "--haproxy-clientip",
			"--proxy-service-name", "--proxy-pinnedpubkey", "--proxy-crlfile", "--proxy-cert-type",
			"--proxy-key-type", "--proxy-tls13-ciphers", "--noproxy",
		}
		for _, flag := range proxyFlags {
			for _, cmd := range []string{
				"curl " + flag + " http://u:psecret@proxy.internal:1080 https://target.example.com/ok",
				"curl " + flag + "=http://u:psecret@proxy.internal:1080 https://target.example.com/ok",
			} {
				req, err := anansi.ParseCURL(cmd)
				if err != nil {
					t.Fatalf("ParseCURL(%q) error: %v", cmd, err)
				}
				if req.URL != "https://target.example.com/ok" {
					t.Fatalf("ParseCURL(%q) URL = %q, want target URL", cmd, req.URL)
				}
				if strings.Contains(req.URL, "psecret") || strings.Contains(req.Headers.Get("Authorization"), "psecret") {
					t.Fatalf("ParseCURL(%q) leaked proxy secret", cmd)
				}
			}
		}
	})
}

func TestParseCURL_Errors(t *testing.T) {
	t.Parallel()

	errorCases := []struct {
		name     string
		cmd      string
		wantIs   error
		wantSubs string
	}{
		{name: "empty", cmd: "   ", wantSubs: "empty"},
		{name: "curl only", cmd: "curl", wantSubs: "missing URL"},
		{name: "unclosed single quote", cmd: "curl 'https://example.com", wantSubs: "unclosed single quote"},
		{name: "unclosed double quote", cmd: `curl "https://example.com`, wantSubs: "unclosed double quote"},
		{name: "unclosed ansi-c quote", cmd: `curl $'https://example.com`, wantSubs: "unclosed ANSI-C quote"},
		{name: "unclosed ansi-c trailing backslash", cmd: `curl $'abc\`, wantSubs: "unclosed ANSI-C quote"},
		{name: "missing header value", cmd: "curl https://example.com -H", wantSubs: "requires a value"},
		{name: "missing long flag value", cmd: "curl https://example.com --proxy", wantSubs: "requires a value"},
		{name: "blocked ftp scheme", cmd: "curl ftp://example.com/file", wantIs: anansi.ErrBlockedAddress},
		{name: "blocked file scheme", cmd: "curl file:///etc/passwd", wantIs: anansi.ErrBlockedAddress},
		{name: "oversized input", cmd: "curl https://example.com -d " + strings.Repeat("a", (1<<20)+1), wantSubs: "exceeds"},
		{name: "invalid method spaces", cmd: "curl -X 'GET POST' https://example.com", wantSubs: "invalid HTTP method"},
		{name: "invalid method crlf", cmd: "curl -X $'GET\\r\\n' https://example.com", wantSubs: "invalid HTTP method"},
		{name: "invalid method colon", cmd: "curl -X 'GET:1' https://example.com", wantSubs: "invalid HTTP method"},
		{name: "invalid method empty", cmd: "curl -X '' https://example.com", wantSubs: "invalid HTTP method"},
		{name: "invalid header name space", cmd: "curl -H 'Bad Name: 1' https://example.com", wantSubs: "invalid header name"},
		{name: "invalid header name trailing space", cmd: "curl -H 'BadName : 1' https://example.com", wantSubs: "invalid header name"},
		{name: "invalid header name empty colon", cmd: "curl -H ': val' https://example.com", wantSubs: "invalid header name"},
		{name: "invalid header name empty semicolon", cmd: "curl -H ';' https://example.com", wantSubs: "invalid header name"},
		{name: "invalid header name non-tchar", cmd: "curl -H 'Bad(Name): 1' https://example.com", wantSubs: "invalid header name"},
		{name: "header crlf injection", cmd: "curl -H $'X-A: 1\\r\\nX-Evil: 2' https://example.com", wantSubs: "invalid control character"},
		{name: "header trailing crlf", cmd: "curl -H $'X-A: 1\\r\\n' https://example.com", wantSubs: "invalid control character"},
		{name: "header nul byte", cmd: "curl -H $'X-A: a\\x00b' https://example.com", wantSubs: "invalid control character"},
		{name: "header del byte", cmd: "curl -H $'X-A: a\\x7fb' https://example.com", wantSubs: "invalid control character"},
		{name: "user-agent crlf injection", cmd: "curl -A $'UA\\r\\nEvil: 1' https://example.com", wantSubs: "invalid control character"},
		{name: "referer crlf injection", cmd: "curl -e $'https://ref.test\\nEvil: 1' https://example.com", wantSubs: "invalid control character"},
		{name: "cookie crlf injection", cmd: "curl -b $'sid=1\\r\\nEvil: 1' https://example.com", wantSubs: "invalid control character"},
		{name: "basic auth nul injection", cmd: "curl -u $'alice:p\\x00w' https://example.com", wantSubs: "invalid control character"},
		{name: "basic auth crlf injection", cmd: "curl -u $'alice:p\\r\\nw' https://example.com", wantSubs: "invalid control character"},
		{name: "invalid Host userinfo", cmd: "curl -H 'Host: user@evil.com' https://example.com", wantSubs: "invalid Host header"},
		{name: "invalid Host path", cmd: "curl -H 'Host: evil.com/path' https://example.com", wantSubs: "invalid Host header"},
		{name: "invalid Host query", cmd: "curl -H 'Host: evil.com?q=1' https://example.com", wantSubs: "invalid Host header"},
		{name: "invalid Host fragment", cmd: "curl -H 'Host: evil.com#frag' https://example.com", wantSubs: "invalid Host header"},
		{name: "invalid Host whitespace", cmd: "curl -H 'Host: a.com b.com' https://example.com", wantSubs: "invalid Host header"},
		{name: "invalid Host empty semicolon", cmd: "curl -H 'Host;' https://example.com", wantSubs: "Host header must not be empty"},
		{name: "-G query newline rejected", cmd: "curl -G https://example.com -d $'a=1\\nb'", wantSubs: "invalid control character"},
		{name: "-G query cr rejected", cmd: "curl -G https://example.com -d $'a=1\\rb'", wantSubs: "invalid control character"},
		{name: "-G query nul rejected", cmd: "curl -G https://example.com -d $'a=1\\x00b'", wantSubs: "invalid control character"},
		{name: "-G query del rejected", cmd: "curl -G https://example.com -d $'a=1\\x7fb'", wantSubs: "invalid control character"},
	}

	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := anansi.ParseCURL(tc.cmd)
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if tc.wantIs != nil && !errors.Is(err, tc.wantIs) {
				t.Fatalf("err = %v, want errors.Is(_, %v)", err, tc.wantIs)
			}
			if tc.wantSubs != "" && !strings.Contains(err.Error(), tc.wantSubs) {
				t.Fatalf("err = %q, want substring %q", err.Error(), tc.wantSubs)
			}
		})
	}
}

func TestStripTrackingParams(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		raw    string
		extras []string
		want   string
	}{
		{
			name: "no query unchanged",
			raw:  "https://example.com/path#frag",
			want: "https://example.com/path#frag",
		},
		{
			name: "non-tracking unchanged verbatim",
			raw:  "https://example.com/s?z=2&a=1&b=hello%20world#top",
			want: "https://example.com/s?z=2&a=1&b=hello%20world#top",
		},
		{
			name: "preserves order and fragment while removing utm and click ids",
			raw:  "https://example.com/item?z=9&utm_source=twitter&UTM_MEDIUM=cpc&id=42&fbclid=abc&gclid=def&spm=a.b&a=1#reviews",
			want: "https://example.com/item?z=9&id=42&a=1#reviews",
		},
		{
			name: "all builtin tracking params removed cleanly without trailing ?",
			raw: "https://example.com/p?utm_campaign=x&dclid=1&gbraid=2&wbraid=3&msclkid=4&mc_cid=5&mc_eid=6" +
				"&scm=7&igshid=8&yclid=9&_ga=10&_gl=11&_hsenc=12&_hsmi=13&ref_src=14&ref_url=15&si=16&vero_id=17&mkt_tok=18#sec",
			want: "https://example.com/p#sec",
		},
		{
			name:   "extra exact and wildcard prefix params",
			raw:    "https://example.com/p?keep=1&trk_id=99&TRK_SRC=app&CustomRef=abc&trk=keepme",
			extras: []string{"trk_*", "customref"},
			want:   "https://example.com/p?keep=1&trk=keepme",
		},
		{
			name: "percent-encoded tracking key",
			raw:  "https://example.com/p?utm%5Fsource=mail&page=2",
			want: "https://example.com/p?page=2",
		},
		{
			name: "relative URL supported",
			raw:  "/articles/go?page=3&utm_content=btn&sort=asc",
			want: "/articles/go?page=3&sort=asc",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := anansi.StripTrackingParams(tc.raw, tc.extras...)
			if err != nil {
				t.Fatalf("StripTrackingParams error: %v", err)
			}
			if got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}

	// Invalid URL with credentials must be redacted in error.
	if _, err := anansi.StripTrackingParams("http://user:topsecret@bad\x7fhost/p"); err == nil {
		t.Fatal("expected error for invalid URL")
	} else if strings.Contains(err.Error(), "topsecret") {
		t.Fatalf("credentials leaked in error: %v", err)
	}
}

func TestCleanText(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		in   string
		want string
	}{
		{name: "empty", in: "", want: ""},
		{name: "invisible only", in: "\uFEFF\u200B\u200C\u200D\u00AD\u00A0\u3000 \t\n\r\x00\x1F\x7F", want: ""},
		{name: "BOM and soft hyphen and ZWSP", in: "\uFEFFhel\u00ADlo\u200Bworld", want: "helloworld"},
		{name: "bidi marks and invisible math", in: "\u202Aleft\u202C \u2066iso\u2069 \u2060join\u2064", want: "left iso join"},
		{name: "NBSP full-width and tabs collapse", in: "\u3000  Hello\u00A0\u00A0\t\n\r\u3000World\u2003!  ", want: "Hello World !"},
		{name: "invisible between spaces still collapses", in: "foo \u200B \uFEFF bar", want: "foo bar"},
		{name: "ASCII control bytes stripped", in: "a\x00b\x07c\x1Bd\x7Fe", want: "abcde"},
		{name: "vertical tab and form feed collapse to space", in: "hello\fworld\vagain", want: "hello world again"},
		{name: "leading and trailing vertical tab and form feed trimmed", in: "\v\f hello\f\v world \v\f", want: "hello world"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := anansi.CleanText(tc.in); got != tc.want {
				t.Errorf("CleanText(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestParseWebTime(t *testing.T) {
	t.Parallel()

	cst := time.FixedZone("CST", 8*3600)
	now := time.Date(2026, 12, 24, 15, 30, 45, 0, cst)
	opts := []anansi.WebTimeOption{anansi.WithWebTimeNow(now), anansi.WithWebTimeLocation(cst)}

	cases := []struct {
		name string
		raw  string
		want time.Time
	}{
		// Unix timestamps
		{name: "unix sec", raw: "1700000000", want: time.Unix(1700000000, 0).In(cst)},
		{name: "unix ms", raw: "1700000000123", want: time.UnixMilli(1700000000123).In(cst)},
		// Standard formats
		{name: "RFC3339", raw: "2026-12-24T07:30:45Z", want: time.Date(2026, 12, 24, 7, 30, 45, 0, time.UTC)},
		{name: "RFC3339Nano", raw: "2026-12-24T15:30:45.123456+08:00", want: time.Date(2026, 12, 24, 15, 30, 45, 123456000, cst)},
		{name: "RFC1123Z", raw: "Thu, 24 Dec 2026 15:30:45 +0800", want: now},
		{name: "RFC1123", raw: "Thu, 24 Dec 2026 07:30:45 GMT", want: time.Date(2026, 12, 24, 7, 30, 45, 0, time.UTC)},
		{name: "RFC822Z", raw: "24 Dec 26 15:30 +0800", want: time.Date(2026, 12, 24, 15, 30, 0, 0, cst)},
		{name: "RFC822", raw: "24 Dec 26 07:30 UTC", want: time.Date(2026, 12, 24, 7, 30, 0, 0, time.UTC)},
		{name: "HTML5 local ISO datetime", raw: "2026-12-24T14:30:05", want: time.Date(2026, 12, 24, 14, 30, 5, 0, cst)},
		{name: "HTML5 local ISO date min", raw: "2026-12-24T14:30", want: time.Date(2026, 12, 24, 14, 30, 0, 0, cst)},
		{name: "dash datetime", raw: "2026-12-24 14:30:05", want: time.Date(2026, 12, 24, 14, 30, 5, 0, cst)},
		{name: "dash date min", raw: "2026-12-24 14:30", want: time.Date(2026, 12, 24, 14, 30, 0, 0, cst)},
		{name: "slash datetime", raw: "2026/01/05 09:05:03", want: time.Date(2026, 1, 5, 9, 5, 3, 0, cst)},
		{name: "slash date min", raw: "2026/1/5 09:05", want: time.Date(2026, 1, 5, 9, 5, 0, 0, cst)},
		{name: "dash date", raw: "2026-12-24", want: time.Date(2026, 12, 24, 0, 0, 0, 0, cst)},
		{name: "slash date", raw: "2026/12/24", want: time.Date(2026, 12, 24, 0, 0, 0, 0, cst)},
		{name: "dot datetime", raw: "2026.12.24 14:30:05", want: time.Date(2026, 12, 24, 14, 30, 5, 0, cst)},
		{name: "dot date", raw: "2026.12.24", want: time.Date(2026, 12, 24, 0, 0, 0, 0, cst)},
		// Chinese absolute dates (with noise cleaned by CleanText)
		{name: "zh full datetime", raw: "\uFEFF2026年12月24日\u00A014:30:05", want: time.Date(2026, 12, 24, 14, 30, 5, 0, cst)},
		{name: "zh full min", raw: "2026年1月5日 9:05", want: time.Date(2026, 1, 5, 9, 5, 0, 0, cst)},
		{name: "zh full date", raw: "2026年1月5日", want: time.Date(2026, 1, 5, 0, 0, 0, 0, cst)},
		{name: "zh month day min", raw: "12月24日 14:30", want: time.Date(2026, 12, 24, 14, 30, 0, 0, cst)},
		{name: "zh month day", raw: "1月5日", want: time.Date(2026, 1, 5, 0, 0, 0, 0, cst)},
		// Chinese relative times
		{name: "zh just now", raw: "刚刚", want: now},
		{name: "zh secs ago", raw: "30秒前", want: now.Add(-30 * time.Second)},
		{name: "zh mins ago", raw: "5分钟前", want: now.Add(-5 * time.Minute)},
		{name: "zh hours ago", raw: "2小时前", want: now.Add(-2 * time.Hour)},
		{name: "zh days ago", raw: "3天前", want: now.AddDate(0, 0, -3)},
		{name: "zh weeks ago", raw: "2周前", want: now.AddDate(0, 0, -14)},
		{name: "zh months ago long", raw: "3个月前", want: now.AddDate(0, -3, 0)},
		{name: "zh months ago short", raw: "2月前", want: now.AddDate(0, -2, 0)},
		{name: "zh years ago", raw: "1年前", want: now.AddDate(-1, 0, 0)},
		{name: "zh today", raw: "今天", want: time.Date(2026, 12, 24, 0, 0, 0, 0, cst)},
		{name: "zh today hm", raw: "今天 14:20", want: time.Date(2026, 12, 24, 14, 20, 0, 0, cst)},
		{name: "zh yesterday hms", raw: "昨天 08:15:30", want: time.Date(2026, 12, 23, 8, 15, 30, 0, cst)},
		{name: "zh day before yesterday", raw: "前天 23:59", want: time.Date(2026, 12, 22, 23, 59, 0, 0, cst)},
		// English relative times
		{name: "en just now", raw: "  Just   Now ", want: now},
		{name: "en a sec ago", raw: "a sec ago", want: now.Add(-time.Second)},
		{name: "en secs ago", raw: "45 seconds ago", want: now.Add(-45 * time.Second)},
		{name: "en an min", raw: "1 min ago", want: now.Add(-time.Minute)},
		{name: "en mins ago", raw: "12 Minutes Ago", want: now.Add(-12 * time.Minute)},
		{name: "en an hour ago", raw: "an hour ago", want: now.Add(-time.Hour)},
		{name: "en hrs ago", raw: "3 hrs ago", want: now.Add(-3 * time.Hour)},
		{name: "en days ago", raw: "4 days ago", want: now.AddDate(0, 0, -4)},
		{name: "en a week ago", raw: "a week ago", want: now.AddDate(0, 0, -7)},
		{name: "en months ago", raw: "2 months ago", want: now.AddDate(0, -2, 0)},
		{name: "en years ago", raw: "2 YEARS AGO", want: now.AddDate(-2, 0, 0)},
		{name: "en today", raw: "today", want: time.Date(2026, 12, 24, 0, 0, 0, 0, cst)},
		{name: "en today hm", raw: "Today 09:05", want: time.Date(2026, 12, 24, 9, 5, 0, 0, cst)},
		{name: "en yesterday hms", raw: "YESTERDAY 18:45:10", want: time.Date(2026, 12, 23, 18, 45, 10, 0, cst)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := anansi.ParseWebTime(tc.raw, opts...)
			if err != nil {
				t.Fatalf("ParseWebTime(%q) error: %v", tc.raw, err)
			}
			if !got.Equal(tc.want) {
				t.Errorf("ParseWebTime(%q) = %v, want %v", tc.raw, got, tc.want)
			}
		})
	}

	// Inherits now.Location() when WithWebTimeLocation is not passed.
	gotInherit, err := anansi.ParseWebTime("2026-12-24 10:00", anansi.WithWebTimeNow(now))
	if err != nil || !gotInherit.Equal(time.Date(2026, 12, 24, 10, 0, 0, 0, cst)) {
		t.Fatalf("location inheritance failed: got=%v err=%v", gotInherit, err)
	}

	badInputs := []string{
		"", " \u200B ", "not a date",
		"2026年2月30日", "2026年13月01日", "今天 25:00", "今天 12:60", "yesterday 12:00:60",
		"100001天前", "999999999999999999999 hours ago", "100001 seconds ago",
	}
	for _, raw := range badInputs {
		if _, err := anansi.ParseWebTime(raw, opts...); err == nil {
			t.Errorf("ParseWebTime(%q) succeeded, want error", raw)
		}
	}
}

func TestRetryDo(t *testing.T) {
	t.Run("nil fn rejected", func(t *testing.T) {
		if _, err := anansi.RetryDo[int](context.Background(), 3, time.Millisecond, time.Second, nil); err == nil {
			t.Fatal("expected error for nil fn")
		}
	})

	t.Run("clamps attempts < 1 to 1", func(t *testing.T) {
		calls := 0
		val, err := anansi.RetryDo(context.Background(), 0, time.Millisecond, time.Second, func(_ context.Context, attempt int) (string, error) {
			calls++
			if attempt != 0 {
				t.Errorf("attempt = %d, want 0", attempt)
			}
			return "ok", nil
		})
		if err != nil || val != "ok" || calls != 1 {
			t.Fatalf("got val=%q err=%v calls=%d", val, err, calls)
		}
	})

	t.Run("exponential backoff and eventual success", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			var timestamps []time.Duration
			var seenAttempts []int

			val, err := anansi.RetryDo(context.Background(), 4, 100*time.Millisecond, 250*time.Millisecond, func(_ context.Context, attempt int) (int, error) {
				timestamps = append(timestamps, time.Since(start))
				seenAttempts = append(seenAttempts, attempt)
				if attempt < 3 {
					return 0, errors.New("transient")
				}
				return 42, nil
			})
			if err != nil || val != 42 {
				t.Fatalf("got val=%d err=%v, want 42 nil", val, err)
			}
			// Waits: 100ms, 200ms, 250ms (capped at maxDur).
			wantDelays := []time.Duration{0, 100 * time.Millisecond, 300 * time.Millisecond, 550 * time.Millisecond}
			for i, w := range wantDelays {
				if timestamps[i] != w || seenAttempts[i] != i {
					t.Fatalf("attempt %d: ts=%v attemptIdx=%d, want ts=%v idx=%d", i, timestamps[i], seenAttempts[i], w, i)
				}
			}
		})
	})

	t.Run("honors RetryAfter", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			calls := 0
			val, err := anansi.RetryDo(context.Background(), 3, 10*time.Millisecond, 50*time.Millisecond, func(_ context.Context, attempt int) (string, error) {
				calls++
				if attempt == 0 {
					return "", anansi.Retry(errors.New("429"), anansi.WithRetryAfter(500*time.Millisecond))
				}
				return "done", nil
			})
			if err != nil || val != "done" || calls != 2 {
				t.Fatalf("got val=%q err=%v calls=%d", val, err, calls)
			}
			if elapsed := time.Since(start); elapsed != 500*time.Millisecond {
				t.Fatalf("elapsed = %v, want 500ms", elapsed)
			}
		})
	})

	t.Run("stops immediately on non-retryable errors without sleeping", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
		}{
			{"fatal", anansi.Fatal(errors.New("boom"))},
			{"drop", anansi.ErrDrop},
			{"blocked_address", anansi.ErrBlockedAddress},
			{"host_not_allowed", anansi.ErrHostNotAllowed},
			{"disallowed_content_type", anansi.ErrDisallowedContentType},
			{"robots_disallowed", anansi.ErrRobotsDisallowed},
			{"client_closed", anansi.ErrClientClosed},
			{"downloader_closed", anansi.ErrDownloaderClosed},
			{"engine_closed", anansi.ErrEngineClosed},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					start := time.Now()
					calls := 0
					_, err := anansi.RetryDo(context.Background(), 5, time.Second, 10*time.Second, func(_ context.Context, _ int) (int, error) {
						calls++
						return 0, tc.err
					})
					if !errors.Is(err, tc.err) || calls != 1 || time.Since(start) != 0 {
						t.Fatalf("got err=%v calls=%d elapsed=%v", err, calls, time.Since(start))
					}
				})
			})
		}
	})

	t.Run("context cancel before attempt and during sleep", func(t *testing.T) {
		preCtx, preCancel := context.WithCancel(context.Background())
		preCancel()
		calls := 0
		if _, err := anansi.RetryDo(preCtx, 3, time.Second, time.Second, func(_ context.Context, _ int) (int, error) {
			calls++
			return 0, nil
		}); !errors.Is(err, context.Canceled) || calls != 0 {
			t.Fatalf("pre-canceled ctx: err=%v calls=%d", err, calls)
		}

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			defer cancel()
			start := time.Now()
			_, err := anansi.RetryDo(ctx, 5, time.Second, 5*time.Second, func(_ context.Context, _ int) (int, error) {
				return 0, errors.New("retry me")
			})
			if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 150*time.Millisecond {
				t.Fatalf("mid-sleep cancel: err=%v elapsed=%v", err, time.Since(start))
			}
		})
	})

	t.Run("exhausted attempts returns last error without trailing sleep", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			sentinel := errors.New("still failing")
			_, err := anansi.RetryDo(context.Background(), 3, 100*time.Millisecond, time.Second, func(_ context.Context, _ int) (int, error) {
				return 0, sentinel
			})
			if !errors.Is(err, sentinel) || time.Since(start) != 300*time.Millisecond {
				t.Fatalf("exhausted: err=%v elapsed=%v, want 300ms", err, time.Since(start))
			}
		})
	})
}

func TestHelpersConcurrentRace(t *testing.T) {
	t.Parallel()

	fixedNow := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if _, err := anansi.ParseCookieHeader("Cookie: a=1; b=2"); err != nil {
					t.Errorf("ParseCookieHeader: %v", err)
				}
				if _, err := anansi.ParseCURL("curl -H 'Accept: */*' -d 'x=1' https://example.com/a"); err != nil {
					t.Errorf("ParseCURL: %v", err)
				}
				if _, err := anansi.StripTrackingParams("https://example.com/?a=1&utm_source=x&trk_1=2", "trk_*"); err != nil {
					t.Errorf("StripTrackingParams: %v", err)
				}
				if anansi.CleanText("\uFEFFa\u00A0\u3000b") != "a b" {
					t.Errorf("CleanText mismatch")
				}
				if _, err := anansi.ParseWebTime("5分钟前", anansi.WithWebTimeNow(fixedNow)); err != nil {
					t.Errorf("ParseWebTime: %v", err)
				}
			}
		}()
	}
	wg.Wait()
}

func FuzzParseCURL(f *testing.F) {
	seeds := []string{
		`curl 'https://example.com'`,
		`curl -X POST -H 'A: B' -d $'a\nb\x41\u4e2d\101' https://example.com`,
		`curl -sSL --proxy http://u:p@127.0.0.1:8080 https://example.com`,
		`curl "unclosed`,
		`curl $'unclosed\`,
		`curl -G https://example.com?a=1 -d b=2`,
		`curl -G https://example.com#top -d $'a=1 2#3\n4'`,
		`curl -H 'Host: a.com' -H 'Host: b.com' --proxy1.0 http://u:p@127.0.0.1:8080 https://example.com`,
		`curl file:///etc/passwd`,
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, cmd string) {
		req, err := anansi.ParseCURL(cmd)
		if err != nil {
			return
		}
		if req == nil || req.URL == "" {
			t.Fatalf("ParseCURL(%q) returned invalid request %+v", cmd, req)
		}
		if _, vErr := anansi.ValidateHTTPURL(req.URL); vErr != nil {
			t.Fatalf("ParseCURL(%q) produced non-HTTP URL %q: %v", cmd, req.URL, vErr)
		}
	})
}

func FuzzStripTrackingParams(f *testing.F) {
	seeds := []struct {
		raw   string
		extra string
	}{
		{"https://example.com/?utm_source=a&id=1", "trk_*"},
		{"https://example.com/?a=1&b=2#frag", ""},
		{"https://example.com/?fbclid=1", "custom"},
		{"://bad", "*"},
	}
	for _, s := range seeds {
		f.Add(s.raw, s.extra)
	}
	f.Fuzz(func(t *testing.T, raw, extra string) {
		out, err := anansi.StripTrackingParams(raw, extra)
		if err != nil {
			return
		}
		// Stripping must be idempotent.
		out2, err2 := anansi.StripTrackingParams(out, extra)
		if err2 != nil || out2 != out {
			t.Fatalf("non-idempotent StripTrackingParams(%q, %q): %q -> %q (err=%v)", raw, extra, out, out2, err2)
		}
	})
}

func FuzzParseWebTime(f *testing.F) {
	seeds := []string{
		"1700000000", "1700000000123", "2026-12-24 14:30:05",
		"2026年12月24日 14:30", "刚刚", "5分钟前", "昨天 08:15",
		"just now", "2 hours ago", "yesterday 12:00", "999999999 days ago",
	}
	for _, s := range seeds {
		f.Add(s)
	}
	fixedNow := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	f.Fuzz(func(t *testing.T, raw string) {
		_, _ = anansi.ParseWebTime(raw, anansi.WithWebTimeNow(fixedNow), anansi.WithWebTimeLocation(time.UTC))
	})
}

func FuzzCleanText(f *testing.F) {
	for _, s := range []string{"", "hello world", "\uFEFFa\u200Bb\u00A0\u3000c\x00"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		out := anansi.CleanText(raw)
		if out != anansi.CleanText(out) {
			t.Fatalf("CleanText not idempotent for %q -> %q", raw, out)
		}
		if strings.TrimSpace(out) != out {
			t.Fatalf("CleanText(%q) = %q has surrounding whitespace", raw, out)
		}
	})
}
