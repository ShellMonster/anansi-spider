package tls

import (
	"bufio"
	"bytes"
	"context"
	cryptotls "crypto/tls"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	fhttp "github.com/bogdanfinn/fhttp"
	"github.com/bogdanfinn/fhttp/http2"
	"github.com/bogdanfinn/fhttp/http2/hpack"
	utls "github.com/bogdanfinn/utls"
)

const (
	testChromeJA3   = "771,4865-4866-4867-49195-49199-49196-49200-52393-52392-49171-49172-156-157-47-53,0-23-65281-10-11-35-16-5-13-18-51-45-43-27-17513-21,29-23-24,0"
	testFirefoxJA3  = "771,4865-4867-4866-49195-49199-52393-52392-49196-49200-49162-49161-49171-49172-156-157-47-53,0-23-65281-10-11-35-16-5-34-51-43-13-45-28-21,29-23-24-25-256-257,0"
	testSafariJA3   = "771,4865-4866-4867-49196-49195-52393-49200-49199-52392-49162-49161-49172-49171-157-156-53-47-49160-49170-10,0-23-65281-10-11-16-5-13-18-51-45-43-27-21,29-23-24-25,0"
	testChromeH2    = "1:65536;2:0;4:6291456;6:262144|15663105|0|m,a,s,p"
	testFirefoxH2   = "1:65536;4:131072;5:16384|12517377|3:0:0:201,5:0:0:101,7:0:0:1,9:0:7:1,11:0:3:1,13:0:0:241|m,p,a,s"
	testSafariH2    = "4:4194304;3:100|10485760|0|m,s,p,a"
	testChromeH2Alt = "1=65536,2=0,4=6291456,6=262144|15663105||m,a,s,p"
)

func TestParseJA3ValidAndMalformed(t *testing.T) {
	t.Run("valid_browsers", func(t *testing.T) {
		cases := []struct {
			name         string
			ja3          string
			wantVer      uint16
			wantCiphers  int
			wantExts     int
			wantCurves   int
			wantPointFmt int
		}{
			{"chrome", testChromeJA3, 771, 15, 16, 3, 1},
			{"firefox", testFirefoxJA3, 771, 17, 15, 6, 1},
			{"safari", testSafariJA3, 771, 20, 14, 4, 1},
			{"minimal_empty_optional", "771,4865-4866,,,", 771, 2, 0, 0, 0},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				spec, err := ParseJA3(tc.ja3)
				if err != nil {
					t.Fatalf("ParseJA3(%q) unexpected error: %v", tc.ja3, err)
				}
				if spec.TLSVersion != tc.wantVer {
					t.Fatalf("TLSVersion=%d, want %d", spec.TLSVersion, tc.wantVer)
				}
				if len(spec.Ciphers) != tc.wantCiphers {
					t.Fatalf("len(Ciphers)=%d, want %d", len(spec.Ciphers), tc.wantCiphers)
				}
				if len(spec.Extensions) != tc.wantExts {
					t.Fatalf("len(Extensions)=%d, want %d", len(spec.Extensions), tc.wantExts)
				}
				if len(spec.Curves) != tc.wantCurves {
					t.Fatalf("len(Curves)=%d, want %d", len(spec.Curves), tc.wantCurves)
				}
				if len(spec.PointFormats) != tc.wantPointFmt {
					t.Fatalf("len(PointFormats)=%d, want %d", len(spec.PointFormats), tc.wantPointFmt)
				}
				if got := spec.String(); got != tc.ja3 {
					t.Fatalf("String() round-trip = %q, want %q", got, tc.ja3)
				}
			})
		}
	})

	t.Run("malformed", func(t *testing.T) {
		bad := []string{
			"",
			"   ",
			"771,4865,0,29",          // only 4 fields
			"771,4865,0,29,0,extra",  // 6 fields
			",4865,0,29,0",           // empty version
			"0,4865,0,29,0",          // zero version
			"65536,4865,0,29,0",      // version uint16 overflow
			"abc,4865,0,29,0",        // non-numeric version
			"771,,0,29,0",            // empty ciphers
			"771,4865--4866,0,29,0",  // empty cipher token
			"771,4865-,0,29,0",       // trailing dash
			"771,70000,0,29,0",       // cipher uint16 overflow
			"771,-4865,0,29,0",       // negative / leading dash
			"771,4865,70000,29,0",    // extension overflow
			"771,4865,0-abc,29,0",    // non-numeric extension
			"771,4865,0,70000,0",     // curve overflow
			"771,4865,0,29-,0",       // trailing dash in curves
			"771,4865,0,29,256",      // point format uint8 overflow
			"771,4865,0,29,0-",       // trailing dash in point formats
			"771,4865,0,29,notanint", // non-numeric point format
		}
		for _, in := range bad {
			if _, err := ParseJA3(in); !errors.Is(err, ErrInvalidFingerprint) {
				t.Errorf("ParseJA3(%q) err=%v, want ErrInvalidFingerprint", in, err)
			}
		}
	})
}

func TestParseAkamaiH2ValidAndMalformed(t *testing.T) {
	t.Run("chrome_standard", func(t *testing.T) {
		spec, err := ParseAkamaiH2(testChromeH2)
		if err != nil {
			t.Fatalf("ParseAkamaiH2 failed: %v", err)
		}
		wantOrder := []http2.SettingID{
			http2.SettingHeaderTableSize,
			http2.SettingEnablePush,
			http2.SettingInitialWindowSize,
			http2.SettingMaxHeaderListSize,
		}
		if !slices.Equal(spec.SettingsOrder, wantOrder) {
			t.Fatalf("SettingsOrder=%v, want %v", spec.SettingsOrder, wantOrder)
		}
		if spec.Settings[http2.SettingInitialWindowSize] != 6291456 {
			t.Fatalf("InitialWindowSize=%d, want 6291456", spec.Settings[http2.SettingInitialWindowSize])
		}
		if spec.ConnectionFlow != 15663105 {
			t.Fatalf("ConnectionFlow=%d, want 15663105", spec.ConnectionFlow)
		}
		if len(spec.Priorities) != 0 {
			t.Fatalf("expected 0 priorities, got %d", len(spec.Priorities))
		}
		wantPseudo := []string{":method", ":authority", ":scheme", ":path"}
		if !slices.Equal(spec.PseudoHeaderOrder, wantPseudo) {
			t.Fatalf("PseudoHeaderOrder=%v, want %v", spec.PseudoHeaderOrder, wantPseudo)
		}
	})

	t.Run("chrome_comma_and_equals_empty_priorities", func(t *testing.T) {
		spec, err := ParseAkamaiH2(testChromeH2Alt)
		if err != nil {
			t.Fatalf("ParseAkamaiH2 alt syntax failed: %v", err)
		}
		if spec.Settings[http2.SettingHeaderTableSize] != 65536 || spec.Settings[http2.SettingEnablePush] != 0 {
			t.Fatalf("unexpected settings: %+v", spec.Settings)
		}
		if len(spec.Priorities) != 0 {
			t.Fatalf("expected 0 priorities, got %d", len(spec.Priorities))
		}
	})

	t.Run("firefox_with_priorities", func(t *testing.T) {
		spec, err := ParseAkamaiH2(testFirefoxH2)
		if err != nil {
			t.Fatalf("ParseAkamaiH2 Firefox failed: %v", err)
		}
		if spec.ConnectionFlow != 12517377 {
			t.Fatalf("ConnectionFlow=%d, want 12517377", spec.ConnectionFlow)
		}
		wantPseudo := []string{":method", ":path", ":authority", ":scheme"}
		if !slices.Equal(spec.PseudoHeaderOrder, wantPseudo) {
			t.Fatalf("PseudoHeaderOrder=%v, want %v", spec.PseudoHeaderOrder, wantPseudo)
		}
		if len(spec.Priorities) != 6 {
			t.Fatalf("len(Priorities)=%d, want 6", len(spec.Priorities))
		}
		// Akamai weight 201 -> RFC 7540 zero-indexed wire weight 200; weight 1 -> 0; weight 241 -> 240.
		if spec.Priorities[0].StreamID != 3 || spec.Priorities[0].PriorityParam.Weight != 200 || spec.Priorities[0].PriorityParam.Exclusive {
			t.Fatalf("unexpected priority[0]: %+v", spec.Priorities[0])
		}
		if spec.Priorities[3].StreamID != 9 || spec.Priorities[3].PriorityParam.StreamDep != 7 || spec.Priorities[3].PriorityParam.Weight != 0 {
			t.Fatalf("unexpected priority[3]: %+v", spec.Priorities[3])
		}
		if spec.Priorities[5].StreamID != 13 || spec.Priorities[5].PriorityParam.Weight != 240 {
			t.Fatalf("unexpected priority[5]: %+v", spec.Priorities[5])
		}
	})

	t.Run("safari_and_zero_window_and_exclusive_priority", func(t *testing.T) {
		spec, err := ParseAkamaiH2(testSafariH2)
		if err != nil {
			t.Fatalf("ParseAkamaiH2 Safari failed: %v", err)
		}
		wantPseudo := []string{":method", ":scheme", ":path", ":authority"}
		if !slices.Equal(spec.PseudoHeaderOrder, wantPseudo) {
			t.Fatalf("PseudoHeaderOrder=%v, want %v", spec.PseudoHeaderOrder, wantPseudo)
		}

		spec2, err := ParseAkamaiH2("4:4194304|00|3:1:0:256|m,s,a,p")
		if err != nil {
			t.Fatalf("ParseAkamaiH2 exclusive/00 failed: %v", err)
		}
		if spec2.ConnectionFlow != 0 {
			t.Fatalf("ConnectionFlow=%d, want 0", spec2.ConnectionFlow)
		}
		if len(spec2.Priorities) != 1 || !spec2.Priorities[0].PriorityParam.Exclusive || spec2.Priorities[0].PriorityParam.Weight != 255 {
			t.Fatalf("unexpected priority: %+v", spec2.Priorities)
		}
	})

	t.Run("malformed", func(t *testing.T) {
		bad := []string{
			"",
			"   ",
			"1:65536|15663105|0",                        // only 3 fields
			"1:65536|15663105|0|m,a,s,p|extra",          // 5 fields
			"|15663105|0|m,a,s,p",                       // empty settings
			"1:65536;;2:0|15663105|0|m,a,s,p",           // empty setting pair
			"1:65536;|15663105|0|m,a,s,p",               // trailing separator
			"1_65536|15663105|0|m,a,s,p",                // missing delimiter
			"1:2=3|15663105|0|m,a,s,p",                  // mixed delimiters
			"0:65536|15663105|0|m,a,s,p",                // setting ID 0
			"65536:1|15663105|0|m,a,s,p",                // setting ID uint16 overflow
			"1:4294967296|15663105|0|m,a,s,p",           // setting value uint32 overflow
			"1:65536||0|m,a,s,p",                        // empty window update
			"1:65536|2147483648|0|m,a,s,p",              // window update > 2^31-1
			"1:65536|abc|0|m,a,s,p",                     // non-numeric window update
			"1:65536|15663105|3:0:0|m,a,s,p",            // priority missing weight
			"1:65536|15663105|0:0:0:201|m,a,s,p",        // priority streamID 0
			"1:65536|15663105|3:2:0:201|m,a,s,p",        // priority exclusive not 0/1
			"1:65536|15663105|3:0:2147483648:1|m,a,s,p", // depStreamID overflow
			"1:65536|15663105|3:0:0:0|m,a,s,p",          // weight 0 (must be 1..256)
			"1:65536|15663105|3:0:0:257|m,a,s,p",        // weight 257 overflow
			"1:65536|15663105|0|",                       // empty pseudo-headers
			"1:65536|15663105|0|m,a,s",                  // only 3 pseudo-headers
			"1:65536|15663105|0|m,a,s,x",                // unknown token
			"1:65536|15663105|0|m,m,a,s",                // duplicate token
		}
		for _, in := range bad {
			if _, err := ParseAkamaiH2(in); !errors.Is(err, ErrInvalidFingerprint) {
				t.Errorf("ParseAkamaiH2(%q) err=%v, want ErrInvalidFingerprint", in, err)
			}
		}
	})
}

func TestCustomFingerprintValidationAndBaseInheritance(t *testing.T) {
	// Empty CustomFingerprint rejected.
	if _, err := (CustomFingerprint{}).BuildClientProfile(); !errors.Is(err, ErrInvalidFingerprint) {
		t.Fatalf("empty CustomFingerprint err=%v, want ErrInvalidFingerprint", err)
	}

	// Unknown BaseProfile rejected.
	_, err := (CustomFingerprint{BaseProfile: "nonexistent_999"}).BuildClientProfile()
	if !errors.Is(err, ErrInvalidFingerprint) || !errors.Is(err, ErrUnknownProfile) {
		t.Fatalf("unknown BaseProfile err=%v, want ErrInvalidFingerprint + ErrUnknownProfile", err)
	}

	// Unknown cert compression rejected.
	_, err = (CustomFingerprint{
		JA3:                  testChromeJA3,
		CertCompressionAlgos: []string{"lz4"},
	}).BuildClientProfile()
	if !errors.Is(err, ErrInvalidFingerprint) {
		t.Fatalf("unknown cert compression err=%v, want ErrInvalidFingerprint", err)
	}

	// Empty ALPN entry rejected.
	_, err = (CustomFingerprint{
		JA3:           testChromeJA3,
		ALPNProtocols: []string{"h2", ""},
	}).BuildClientProfile()
	if !errors.Is(err, ErrInvalidFingerprint) {
		t.Fatalf("empty ALPN entry err=%v, want ErrInvalidFingerprint", err)
	}

	// Eager validation at NewDownloader time for WithCustomFingerprint.
	dlBadDefault := NewDownloader(WithCustomFingerprint(CustomFingerprint{JA3: "not-a-ja3"}))
	defer dlBadDefault.Close()
	if !errors.Is(dlBadDefault.Err(), ErrInvalidFingerprint) {
		t.Fatalf("dlBadDefault.Err()=%v, want ErrInvalidFingerprint", dlBadDefault.Err())
	}
	if _, err := dlBadDefault.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://127.0.0.1:1/never"),
	}); !errors.Is(err, ErrInvalidFingerprint) {
		t.Fatalf("dlBadDefault.Download err=%v, want ErrInvalidFingerprint", err)
	}
	if IsTLSHandshakeError(dlBadDefault.Err()) {
		t.Fatalf("ErrInvalidFingerprint must not classify as TLS handshake error")
	}

	// Eager validation at NewDownloader time for WithCustomProfiles.
	dlBadMap := NewDownloader(WithCustomProfiles(map[string]CustomFingerprint{
		"good": {JA3: testChromeJA3, AkamaiH2: testChromeH2},
		"bad":  {AkamaiH2: "bad|akamai"},
	}))
	defer dlBadMap.Close()
	if !errors.Is(dlBadMap.Err(), ErrInvalidFingerprint) {
		t.Fatalf("dlBadMap.Err()=%v, want ErrInvalidFingerprint", dlBadMap.Err())
	}
	if _, err := dlBadMap.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest("https://127.0.0.1:1/never"),
	}); !errors.Is(err, ErrInvalidFingerprint) {
		t.Fatalf("dlBadMap.Download err=%v, want ErrInvalidFingerprint", err)
	}

	// BaseProfile inheritance: JA3-only inherits Firefox H2; AkamaiH2-only inherits Chrome TLS.
	cpJA3Only, err := (CustomFingerprint{
		Name:              "ja3_on_firefox_h2",
		JA3:               testFirefoxJA3,
		BaseProfile:       "firefox_148",
		GREASE:            true,
		PermuteExtensions: true,
		RecordSizeLimit:   16385,
		SupportedVersions: []uint16{utls.VersionTLS13, utls.VersionTLS12},
		SignatureAlgorithms: []uint16{
			uint16(utls.ECDSAWithP256AndSHA256),
			uint16(utls.PSSWithSHA256),
		},
	}).BuildClientProfile()
	if err != nil {
		t.Fatalf("BuildClientProfile ja3_on_firefox_h2 failed: %v", err)
	}
	if !slices.Equal(cpJA3Only.GetPseudoHeaderOrder(), []string{":method", ":path", ":authority", ":scheme"}) {
		t.Fatalf("expected inherited Firefox pseudo-header order, got %v", cpJA3Only.GetPseudoHeaderOrder())
	}
	spec, err := cpJA3Only.GetClientHelloSpec()
	if err != nil {
		t.Fatalf("GetClientHelloSpec failed: %v", err)
	}
	if len(spec.CipherSuites) == 0 || spec.CipherSuites[0] != utls.GREASE_PLACEHOLDER {
		t.Fatalf("expected leading GREASE cipher suite, got %v", spec.CipherSuites)
	}
	if _, ok := spec.Extensions[0].(*utls.UtlsGREASEExtension); !ok {
		t.Fatalf("expected leading GREASE extension, got %T", spec.Extensions[0])
	}

	cpH2Only, err := (CustomFingerprint{
		Name:        "h2_on_chrome_tls",
		AkamaiH2:    testSafariH2,
		BaseProfile: "chrome_150",
	}).BuildClientProfile()
	if err != nil {
		t.Fatalf("BuildClientProfile h2_on_chrome_tls failed: %v", err)
	}
	if !slices.Equal(cpH2Only.GetPseudoHeaderOrder(), []string{":method", ":scheme", ":path", ":authority"}) {
		t.Fatalf("expected overridden Safari pseudo-header order, got %v", cpH2Only.GetPseudoHeaderOrder())
	}
	if cpH2Only.GetConnectionFlow() != 10485760 {
		t.Fatalf("ConnectionFlow=%d, want 10485760", cpH2Only.GetConnectionFlow())
	}
}

func TestCustomFingerprintRealTLSHandshakeHTTP1AndHTTP2(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/fp", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Proto", r.Proto)
		w.Header().Set("X-UA", r.Header.Get("User-Agent"))
		w.Header().Set("X-Custom-Default", r.Header.Get("X-Custom-Default"))
		_, _ = io.WriteString(w, "handshake-ok")
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	roots := certPoolFromServer(t, srv)

	fingerprints := []struct {
		name string
		fp   CustomFingerprint
	}{
		{
			name: "chrome_custom",
			fp: CustomFingerprint{
				Name:                 "custom_chrome",
				JA3:                  testChromeJA3,
				AkamaiH2:             testChromeH2,
				ALPNProtocols:        []string{"h2", "http/1.1"},
				GREASE:               true,
				PermuteExtensions:    true,
				CertCompressionAlgos: []string{"brotli"},
				HeaderOrder:          []string{"user-agent", "accept", "x-custom-default", "accept-encoding"},
				DefaultHeaders: http.Header{
					"User-Agent":       {"AnansiCustomChrome/1.0"},
					"Accept":           {"*/*"},
					"Accept-Encoding":  {"gzip, deflate, br, zstd"},
					"X-Custom-Default": {"chrome-val"},
				},
			},
		},
		{
			name: "firefox_custom_with_priorities",
			fp: CustomFingerprint{
				Name:            "custom_firefox",
				JA3:             testFirefoxJA3,
				AkamaiH2:        testFirefoxH2,
				RecordSizeLimit: 16385,
				HeaderOrder:     []string{"user-agent", "accept", "x-custom-default"},
				DefaultHeaders: http.Header{
					"User-Agent":       {"AnansiCustomFirefox/1.0"},
					"Accept":           {"text/html"},
					"X-Custom-Default": {"firefox-val"},
				},
			},
		},
		{
			name: "safari_custom",
			fp: CustomFingerprint{
				Name:                 "custom_safari",
				JA3:                  testSafariJA3,
				AkamaiH2:             testSafariH2,
				GREASE:               true,
				CertCompressionAlgos: []string{"zlib"},
				DefaultHeaders: http.Header{
					"User-Agent":       {"AnansiCustomSafari/1.0"},
					"X-Custom-Default": {"safari-val"},
				},
			},
		},
	}

	for _, tc := range fingerprints {
		for _, mode := range []struct {
			name      string
			disableH2 bool
			wantProto string
		}{
			{"h2", false, "HTTP/2.0"},
			{"h1", true, "HTTP/1.1"},
		} {
			t.Run(tc.name+"_"+mode.name, func(t *testing.T) {
				dl := NewDownloader(
					WithCustomFingerprint(tc.fp),
					WithDisableHTTP2(mode.disableH2),
					WithRootCAs(roots),
				)
				defer dl.Close()

				if dl.Err() != nil {
					t.Fatalf("unexpected init error: %v", dl.Err())
				}

				resp, err := dl.Download(context.Background(), &anansi.Attempt{
					Request: anansi.NewRequest(srv.URL + "/fp"),
				})
				if err != nil {
					t.Fatalf("Download failed: %v", err)
				}
				if string(resp.Body) != "handshake-ok" {
					t.Fatalf("body=%q, want handshake-ok", resp.Body)
				}
				if got := resp.Headers.Get("X-Proto"); got != mode.wantProto {
					t.Fatalf("proto=%q, want %q", got, mode.wantProto)
				}
				if got := resp.Headers.Get("X-UA"); got != tc.fp.DefaultHeaders.Get("User-Agent") {
					t.Fatalf("UA=%q, want %q", got, tc.fp.DefaultHeaders.Get("User-Agent"))
				}
				if got := resp.Headers.Get("X-Custom-Default"); got != tc.fp.DefaultHeaders.Get("X-Custom-Default") {
					t.Fatalf("X-Custom-Default=%q, want %q", got, tc.fp.DefaultHeaders.Get("X-Custom-Default"))
				}
			})
		}
	}
}

func TestCustomFingerprintWireHTTP2FramesAndHeaderOrder(t *testing.T) {
	// Capture exact HTTP/2 SETTINGS, WINDOW_UPDATE, PRIORITY, PseudoHeaderOrder,
	// and HeaderOrder directly off a real local TLS HTTP/2 connection.
	certSrv := httptest.NewTLSServer(http.NewServeMux())
	tlsCert := certSrv.TLS.Certificates[0]
	certSrv.Close()

	ln, err := cryptotls.Listen("tcp", "127.0.0.1:0", &cryptotls.Config{
		Certificates: []cryptotls.Certificate{tlsCert},
		NextProtos:   []string{"h2"},
	})
	if err != nil {
		t.Fatalf("tls listen: %v", err)
	}
	defer ln.Close()

	type h2Capture struct {
		settings     []http2.Setting
		windowUpdate uint32
		priorities   []http2.Priority
		pseudoOrder  []string
		headerOrder  []string
		err          error
	}
	captureCh := make(chan h2Capture, 1)

	go func() {
		var cap h2Capture
		defer func() { captureCh <- cap }()

		conn, err := ln.Accept()
		if err != nil {
			cap.err = err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

		// Read HTTP/2 client connection preface ("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").
		preface := make([]byte, len(http2.ClientPreface))
		if _, err := io.ReadFull(conn, preface); err != nil {
			cap.err = err
			return
		}

		fr := http2.NewFramer(conn, conn)
		// Send empty server SETTINGS.
		if err := fr.WriteSettings(); err != nil {
			cap.err = err
			return
		}

		dec := hpack.NewDecoder(4096, func(f hpack.HeaderField) {
			if strings.HasPrefix(f.Name, ":") {
				cap.pseudoOrder = append(cap.pseudoOrder, f.Name)
			} else {
				cap.headerOrder = append(cap.headerOrder, f.Name)
			}
		})

		var reqStreamID uint32
		for {
			f, err := fr.ReadFrame()
			if err != nil {
				cap.err = err
				return
			}
			switch frame := f.(type) {
			case *http2.SettingsFrame:
				if !frame.IsAck() {
					_ = frame.ForeachSetting(func(s http2.Setting) error {
						cap.settings = append(cap.settings, s)
						return nil
					})
					_ = fr.WriteSettingsAck()
				}
			case *http2.WindowUpdateFrame:
				if frame.StreamID == 0 {
					cap.windowUpdate = frame.Increment
				}
			case *http2.PriorityFrame:
				cap.priorities = append(cap.priorities, http2.Priority{
					StreamID:      frame.StreamID,
					PriorityParam: frame.PriorityParam,
				})
			case *http2.HeadersFrame:
				reqStreamID = frame.StreamID
				if _, err := dec.Write(frame.HeaderBlockFragment()); err != nil {
					cap.err = err
					return
				}
				if frame.HeadersEnded() {
					// Send minimal 200 OK response and close.
					var hbuf bytes.Buffer
					enc := hpack.NewEncoder(&hbuf)
					_ = enc.WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
					_ = enc.WriteField(hpack.HeaderField{Name: "content-length", Value: "2"})
					_ = fr.WriteHeaders(http2.HeadersFrameParam{
						StreamID:      reqStreamID,
						BlockFragment: hbuf.Bytes(),
						EndHeaders:    true,
					})
					_ = fr.WriteData(reqStreamID, true, []byte("ok"))
					return
				}
			}
		}
	}()

	fp := CustomFingerprint{
		Name:            "wire_h2_firefox",
		JA3:             testFirefoxJA3,
		AkamaiH2:        testFirefoxH2,
		RecordSizeLimit: 16385,
		HeaderOrder:     []string{"x-first", "user-agent", "accept", "x-second"},
		DefaultHeaders: http.Header{
			"User-Agent": {"WireCheck/1.0"},
			"Accept":     {"text/html"},
		},
	}

	dl := NewDownloader(
		WithCustomFingerprint(fp),
		WithInsecureSkipVerify(true),
	)
	defer dl.Close()

	resp, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(
			"https://"+ln.Addr().String()+"/wire",
			anansi.WithHeader("X-Second", "2"),
			anansi.WithHeader("X-First", "1"),
		),
	})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if string(resp.Body) != "ok" {
		t.Fatalf("body=%q, want ok", resp.Body)
	}

	var got h2Capture
	select {
	case got = <-captureCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for HTTP/2 capture")
	}
	if got.err != nil {
		t.Fatalf("server capture error: %v", got.err)
	}

	wantSettings := []http2.Setting{
		{ID: http2.SettingHeaderTableSize, Val: 65536},
		{ID: http2.SettingInitialWindowSize, Val: 131072},
		{ID: http2.SettingMaxFrameSize, Val: 16384},
	}
	if !slices.Equal(got.settings, wantSettings) {
		t.Fatalf("SETTINGS=%v, want %v", got.settings, wantSettings)
	}
	if got.windowUpdate != 12517377 {
		t.Fatalf("WINDOW_UPDATE=%d, want 12517377", got.windowUpdate)
	}
	if len(got.priorities) != 6 {
		t.Fatalf("len(priorities)=%d, want 6 (%+v)", len(got.priorities), got.priorities)
	}
	if got.priorities[0].StreamID != 3 || got.priorities[0].PriorityParam.Weight != 200 {
		t.Fatalf("priorities[0]=%+v, want stream 3 weight 200", got.priorities[0])
	}

	wantPseudo := []string{":method", ":path", ":authority", ":scheme"}
	if !slices.Equal(got.pseudoOrder, wantPseudo) {
		t.Fatalf("PseudoHeaderOrder=%v, want %v", got.pseudoOrder, wantPseudo)
	}

	wantHeaders := []string{"x-first", "user-agent", "accept", "x-second"}
	if !slices.Equal(got.headerOrder, wantHeaders) {
		t.Fatalf("HeaderOrder=%v, want %v", got.headerOrder, wantHeaders)
	}
}

func TestIdentityMiddlewareAndAttemptProfileBridgeEndToEnd(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/zstd", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Got-UA", r.Header.Get("User-Agent"))
		w.Header().Set("X-Got-AE", r.Header.Get("Accept-Encoding"))
		w.Header().Set("X-Got-Sec-CH-UA", r.Header.Get("Sec-Ch-Ua"))
		w.Header().Set("X-Got-Sec-Fetch-Mode", r.Header.Get("Sec-Fetch-Mode"))
		w.Header().Set("X-Got-Upgrade", r.Header.Get("Upgrade-Insecure-Requests"))
		w.Header().Set("X-Got-Custom", r.Header.Get("X-Explicit"))
		w.Header().Set("Content-Encoding", "zstd")
		_, _ = w.Write(compressBytes(t, "zstd", []byte("zstd-identity-ok")))
	})
	mux.HandleFunc("/br", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Got-UA", r.Header.Get("User-Agent"))
		w.Header().Set("X-Got-AE", r.Header.Get("Accept-Encoding"))
		w.Header().Set("X-Got-Sec-CH-UA", r.Header.Get("Sec-Ch-Ua"))
		w.Header().Set("Content-Encoding", "br")
		_, _ = w.Write(compressBytes(t, "br", []byte("br-identity-ok")))
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	roots := certPoolFromServer(t, srv)

	t.Run("chrome_identity_middleware_zstd_coherence", func(t *testing.T) {
		dl := NewDownloader(WithRootCAs(roots))
		defer dl.Close()

		picker := anansi.NewProfilePicker(
			anansi.WithBrowserCategories(anansi.CategoryChrome),
			anansi.WithOS("macos"),
		)
		chain := anansi.Chain(dl.Download, anansi.IdentityMiddleware(picker))

		req := anansi.NewRequest(srv.URL+"/zstd", anansi.WithHeader("X-Explicit", "keep-me"))
		attempt := &anansi.Attempt{Request: req}
		resp, err := chain(context.Background(), attempt)
		if err != nil {
			t.Fatalf("IdentityMiddleware + ext/tls failed: %v", err)
		}
		if attempt.Profile == nil {
			t.Fatal("expected IdentityMiddleware to populate attempt.Profile")
		}
		if string(resp.Body) != "zstd-identity-ok" {
			t.Fatalf("body=%q, want zstd-identity-ok", resp.Body)
		}
		resolvedProf, effectiveBP, err := dl.resolveAttemptProfile(attempt)
		if err != nil {
			t.Fatalf("resolveAttemptProfile: %v", err)
		}
		wantUA := resolvedProf.UserAgent
		wantSecCHUA := resolvedProf.DefaultHeaders.Get("Sec-Ch-Ua")
		if effectiveBP != nil {
			wantUA = effectiveBP.UA
			wantSecCHUA = effectiveBP.Headers["Sec-Ch-Ua"]
		}
		if got := resp.Headers.Get("X-Got-UA"); got != wantUA {
			t.Fatalf("UA=%q, want coherent UA %q", got, wantUA)
		}
		if got := resp.Headers.Get("X-Got-AE"); got != "gzip, deflate, br, zstd" {
			t.Fatalf("Accept-Encoding=%q, want full gzip, deflate, br, zstd", got)
		}
		if got := resp.Headers.Get("X-Got-Sec-CH-UA"); got != wantSecCHUA {
			t.Fatalf("Sec-Ch-Ua=%q, want coherent %q", got, wantSecCHUA)
		}
		if got := resp.Headers.Get("X-Got-Custom"); got != "keep-me" {
			t.Fatalf("X-Explicit=%q, want keep-me", got)
		}
	})

	t.Run("firefox_identity_middleware_br_no_sec_ch_ua", func(t *testing.T) {
		dl := NewDownloader(WithRootCAs(roots))
		defer dl.Close()

		picker := anansi.NewProfilePicker(
			anansi.WithBrowserCategories(anansi.CategoryFirefox),
			anansi.WithOS("*"),
		)
		chain := anansi.Chain(dl.Download, anansi.IdentityMiddleware(picker))

		attempt := &anansi.Attempt{Request: anansi.NewRequest(srv.URL + "/br")}
		resp, err := chain(context.Background(), attempt)
		if err != nil {
			t.Fatalf("Firefox IdentityMiddleware + ext/tls failed: %v", err)
		}
		if string(resp.Body) != "br-identity-ok" {
			t.Fatalf("body=%q, want br-identity-ok", resp.Body)
		}
		if !strings.Contains(resp.Headers.Get("X-Got-UA"), "Firefox/") {
			t.Fatalf("expected Firefox UA, got %q", resp.Headers.Get("X-Got-UA"))
		}
		if got := resp.Headers.Get("X-Got-Sec-CH-UA"); got != "" {
			t.Fatalf("Firefox request must NOT leak Sec-Ch-Ua, got %q", got)
		}
		if got := resp.Headers.Get("X-Got-AE"); got != "gzip, deflate, br, zstd" {
			t.Fatalf("Accept-Encoding=%q, want gzip, deflate, br, zstd", got)
		}
	})

	t.Run("crawler_profile_does_not_leak_chrome_headers", func(t *testing.T) {
		dl := NewDownloader(WithRootCAs(roots))
		defer dl.Close()

		crawlers := anansi.BuiltinProfiles(anansi.CategoryCrawler)
		bp := crawlers[0].Clone()
		attempt := &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL+"/zstd", anansi.WithHeader("User-Agent", "ExplicitOverride/1.0")),
			Profile: &bp,
		}
		resp, err := dl.Download(context.Background(), attempt)
		if err != nil {
			t.Fatalf("crawler direct Attempt.Profile failed: %v", err)
		}
		// Explicit header on Request MUST NOT be overwritten by Attempt.Profile.UA.
		if got := resp.Headers.Get("X-Got-UA"); got != "ExplicitOverride/1.0" {
			t.Fatalf("UA=%q, want ExplicitOverride/1.0", got)
		}
		// Crawler profile must NOT inherit Chrome Sec-Ch-Ua or Sec-Fetch-* defaults.
		if got := resp.Headers.Get("X-Got-Sec-CH-UA"); got != "" {
			t.Fatalf("crawler leaked Sec-Ch-Ua=%q", got)
		}
		if got := resp.Headers.Get("X-Got-Sec-Fetch-Mode"); got != "" {
			t.Fatalf("crawler leaked Sec-Fetch-Mode=%q", got)
		}
		if got := resp.Headers.Get("X-Got-AE"); got != bp.Headers["Accept-Encoding"] {
			t.Fatalf("Accept-Encoding=%q, want %q", got, bp.Headers["Accept-Encoding"])
		}
	})

	t.Run("fetch_mode_does_not_reinject_nav_headers", func(t *testing.T) {
		dl := NewDownloader(WithRootCAs(roots))
		defer dl.Close()

		picker := anansi.NewProfilePicker(
			anansi.WithBrowserCategories(anansi.CategoryChrome),
			anansi.WithOS("macos"),
		)
		chain := anansi.Chain(
			dl.Download,
			anansi.IdentityMiddleware(picker, anansi.WithIdentityMode(anansi.ModeFetch)),
		)

		resp, err := chain(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/zstd"),
		})
		if err != nil {
			t.Fatalf("ModeFetch download failed: %v", err)
		}
		if got := resp.Headers.Get("X-Got-Sec-Fetch-Mode"); got != "cors" {
			t.Fatalf("Sec-Fetch-Mode=%q, want cors", got)
		}
		if got := resp.Headers.Get("X-Got-Upgrade"); got != "" {
			t.Fatalf("ModeFetch re-injected Upgrade-Insecure-Requests=%q", got)
		}
	})

	t.Run("attempt_profile_header_order_and_cookie_referer_slots", func(t *testing.T) {
		firefoxes := anansi.BuiltinProfiles(anansi.CategoryFirefox)
		bp := firefoxes[0].Clone()
		req := anansi.NewRequest("https://example.test/page", anansi.WithHeader("X-Custom", "1"))
		freq, err := buildFHTTPRequest(context.Background(), req, &bp, http.MethodGet, ProfileChrome150, true)
		if err != nil {
			t.Fatalf("buildFHTTPRequest: %v", err)
		}
		order := freq.Header[fhttp.HeaderOrderKey]
		for i, h := range bp.HeaderOrder {
			if order[i] != strings.ToLower(h) {
				t.Fatalf("order[%d]=%q, want lowercased %q (full=%v)", i, order[i], strings.ToLower(h), order)
			}
		}
		if !slices.Contains(order, "referer") || !slices.Contains(order, "cookie") {
			t.Fatalf("Attempt.Profile HeaderOrder must preserve referer & cookie slots: %v", order)
		}
		if slices.Index(order, "cookie") >= slices.Index(order, "x-custom") {
			t.Fatalf("expected cookie slot before caller extra x-custom: %v", order)
		}
	})

	t.Run("attempt_profile_header_order_on_wire", func(t *testing.T) {
		certSrv := httptest.NewTLSServer(http.NewServeMux())
		tlsCert := certSrv.TLS.Certificates[0]
		certSrv.Close()

		ln, err := cryptotls.Listen("tcp", "127.0.0.1:0", &cryptotls.Config{
			Certificates: []cryptotls.Certificate{tlsCert},
			NextProtos:   []string{"http/1.1"},
		})
		if err != nil {
			t.Fatalf("tls listen: %v", err)
		}
		defer ln.Close()

		orderCh := make(chan []string, 1)
		go func() {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			br := bufio.NewReader(conn)
			_, _ = br.ReadString('\n')
			var got []string
			for {
				line, err := br.ReadString('\n')
				if err != nil {
					break
				}
				trimmed := strings.TrimRight(line, "\r\n")
				if trimmed == "" {
					break
				}
				if name, _, ok := strings.Cut(trimmed, ":"); ok {
					got = append(got, strings.ToLower(strings.TrimSpace(name)))
				}
			}
			orderCh <- got
			_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
		}()

		dl := NewDownloader(WithDisableHTTP2(true), WithInsecureSkipVerify(true))
		defer dl.Close()

		// Use an exact-match root Firefox 135 profile so Attempt.Profile.HeaderOrder
		// governs on the wire directly without alias reconciliation.
		firefoxes := anansi.BuiltinProfiles(anansi.CategoryFirefox)
		var bp anansi.BrowserProfile
		for _, candidate := range firefoxes {
			if candidate.TLSKey == "firefox_135" {
				bp = candidate.Clone()
				break
			}
		}
		if bp.TLSKey == "" {
			t.Fatal("missing firefox_135 root profile")
		}
		_, err = dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest("https://" + ln.Addr().String() + "/"),
			Profile: &bp,
		})
		if err != nil {
			t.Fatalf("Firefox Attempt.Profile wire test failed: %v", err)
		}

		gotOrder := <-orderCh
		expectedPresent := []string{
			"user-agent",
			"accept",
			"accept-language",
			"accept-encoding",
			"upgrade-insecure-requests",
			"sec-fetch-dest",
			"sec-fetch-mode",
			"sec-fetch-site",
			"sec-fetch-user",
			"priority",
		}
		for _, want := range expectedPresent {
			if !slices.Contains(gotOrder, want) {
				t.Fatalf("missing Firefox header %q in %v", want, gotOrder)
			}
		}
		lastIdx := -1
		for _, h := range bp.HeaderOrder {
			lh := strings.ToLower(h)
			idx := slices.Index(gotOrder, lh)
			if idx == -1 {
				continue
			}
			if idx <= lastIdx {
				t.Fatalf("Firefox header %q at idx %d out of order (prev %d) in %v", lh, idx, lastIdx, gotOrder)
			}
			lastIdx = idx
		}
	})
}

func TestProfileResolutionPrecedenceAndCustomProfiles(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	roots := certPoolFromServer(t, srv)

	fpDefault := CustomFingerprint{
		Name:     "default_fp",
		JA3:      testChromeJA3,
		AkamaiH2: testChromeH2,
	}
	fpCustomA := CustomFingerprint{
		Name:     "custom_a",
		JA3:      testFirefoxJA3,
		AkamaiH2: testFirefoxH2,
	}
	fpCustomB := CustomFingerprint{
		Name:     "custom_b",
		JA3:      testSafariJA3,
		AkamaiH2: testSafariH2,
	}

	dl := NewDownloader(
		WithRootCAs(roots),
		WithCustomFingerprint(fpDefault),
		WithCustomProfiles(map[string]CustomFingerprint{
			"custom_a": fpCustomA,
			"custom_b": fpCustomB,
		}),
	)
	defer dl.Close()

	// 1. Default -> WithCustomFingerprint (fpDefault).
	pDef, err := dl.resolveProfile(&anansi.Attempt{Request: anansi.NewRequest(srv.URL + "/")})
	if err != nil {
		t.Fatalf("resolve default failed: %v", err)
	}
	if pDef.customPoolKey != fpDefault.CanonicalKey() {
		t.Fatalf("default poolKey=%q, want %q", pDef.customPoolKey, fpDefault.CanonicalKey())
	}

	// 2. Attempt.Profile.TLSKey overrides default (both built-in and registered custom).
	bpFirefox := anansi.BuiltinProfiles(anansi.CategoryFirefox)[0].Clone()
	pAttempt, err := dl.resolveProfile(&anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/"),
		Profile: &bpFirefox,
	})
	if err != nil {
		t.Fatalf("resolve Attempt.Profile failed: %v", err)
	}
	if pAttempt.TLSClientKey != "firefox_135" {
		t.Fatalf("Attempt.Profile resolved TLSClientKey=%q, want firefox_135", pAttempt.TLSClientKey)
	}

	bpCustom := anansi.BrowserProfile{Name: "custom_bp", TLSKey: "custom_a"}
	pAttemptCustom, err := dl.resolveProfile(&anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/"),
		Profile: &bpCustom,
	})
	if err != nil {
		t.Fatalf("resolve Attempt.Profile custom failed: %v", err)
	}
	if pAttemptCustom.customPoolKey != fpCustomA.CanonicalKey() {
		t.Fatalf("Attempt.Profile custom poolKey=%q, want %q", pAttemptCustom.customPoolKey, fpCustomA.CanonicalKey())
	}

	// 3. MetaTLSProfile overrides Attempt.Profile.TLSKey AND default.
	reqMeta := anansi.NewRequest(srv.URL + "/")
	if err := reqMeta.SetMeta(MetaTLSProfile, "custom_b"); err != nil {
		t.Fatalf("SetMeta failed: %v", err)
	}
	pMeta, err := dl.resolveProfile(&anansi.Attempt{
		Request: reqMeta,
		Profile: &bpFirefox,
	})
	if err != nil {
		t.Fatalf("resolve MetaTLSProfile failed: %v", err)
	}
	if pMeta.customPoolKey != fpCustomB.CanonicalKey() {
		t.Fatalf("MetaTLSProfile poolKey=%q, want %q", pMeta.customPoolKey, fpCustomB.CanonicalKey())
	}

	// 4. Unknown MetaTLSProfile and unknown Attempt.Profile.TLSKey return ErrUnknownProfile.
	reqBadMeta := anansi.NewRequest(srv.URL + "/")
	_ = reqBadMeta.SetMeta(MetaTLSProfile, "does_not_exist_999")
	if _, err := dl.Download(context.Background(), &anansi.Attempt{Request: reqBadMeta}); !errors.Is(err, ErrUnknownProfile) {
		t.Fatalf("unknown MetaTLSProfile err=%v, want ErrUnknownProfile", err)
	}
	if _, err := dl.Download(context.Background(), &anansi.Attempt{
		Request: anansi.NewRequest(srv.URL + "/"),
		Profile: &anansi.BrowserProfile{TLSKey: "does_not_exist_999"},
	}); !errors.Is(err, ErrUnknownProfile) {
		t.Fatalf("unknown Attempt.Profile.TLSKey err=%v, want ErrUnknownProfile", err)
	}
}

func TestPoolIsolationCustomFingerprintsAndEnableHTTP3(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "pool-ok")
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	roots := certPoolFromServer(t, srv)

	fp1 := CustomFingerprint{
		Name:     "same_name",
		JA3:      testChromeJA3,
		AkamaiH2: testChromeH2,
		GREASE:   false,
	}
	fp2 := CustomFingerprint{
		Name:     "same_name",
		JA3:      testChromeJA3,
		AkamaiH2: testChromeH2,
		GREASE:   true, // Only GREASE differs -> MUST have distinct CanonicalKey!
	}
	fp3 := CustomFingerprint{
		Name:     "firefox_fp",
		JA3:      testFirefoxJA3,
		AkamaiH2: testFirefoxH2,
	}

	if fp1.CanonicalKey() == fp2.CanonicalKey() {
		t.Fatalf("CanonicalKey must distinguish GREASE=false vs GREASE=true: %q", fp1.CanonicalKey())
	}
	if fp1.CanonicalKey() == fp3.CanonicalKey() {
		t.Fatalf("CanonicalKey must distinguish Chrome vs Firefox specs: %q", fp1.CanonicalKey())
	}

	dl := NewDownloader(
		WithRootCAs(roots),
		WithCustomProfiles(map[string]CustomFingerprint{
			"fp1": fp1,
			"fp2": fp2,
			"fp3": fp3,
		}),
	)
	defer dl.Close()

	// Execute requests across fp1, fp1 (reused), fp2, fp3 -> pool must isolate into 3 distinct clients.
	for _, name := range []string{"fp1", "fp1", "fp2", "fp3"} {
		req := anansi.NewRequest(srv.URL + "/")
		if err := req.SetMeta(MetaTLSProfile, name); err != nil {
			t.Fatalf("SetMeta(%q): %v", name, err)
		}
		resp, err := dl.Download(context.Background(), &anansi.Attempt{Request: req})
		if err != nil {
			t.Fatalf("Download(%q) failed: %v", name, err)
		}
		if string(resp.Body) != "pool-ok" {
			t.Fatalf("body=%q, want pool-ok", resp.Body)
		}
	}
	if got := dl.PoolStats().TLSClientPoolSize; got != 3 {
		t.Fatalf("TLSClientPoolSize=%d, want 3 distinct pooled clients for 3 custom fingerprints", got)
	}

	// Verify WithEnableHTTP3 symmetry & pool key distinction.
	dlH3Off := NewDownloader(WithRootCAs(roots), WithEnableHTTP3(false))
	defer dlH3Off.Close()
	if !dlH3Off.cfg.DisableHTTP3 {
		t.Fatal("WithEnableHTTP3(false) should set DisableHTTP3=true")
	}

	dlH3On := NewDownloader(WithRootCAs(roots), WithEnableHTTP3(true))
	defer dlH3On.Close()
	if dlH3On.cfg.DisableHTTP3 {
		t.Fatal("WithEnableHTTP3(true) should set DisableHTTP3=false")
	}

	// Download on both H3-disabled and H3-enabled downloaders and verify their
	// pool keys explicitly record distinct enableH3 flags.
	for _, tc := range []struct {
		name     string
		dl       *Downloader
		wantH3   bool
	}{
		{"h3_off", dlH3Off, false},
		{"h3_on", dlH3On, true},
	} {
		resp, err := tc.dl.Download(context.Background(), &anansi.Attempt{
			Request: anansi.NewRequest(srv.URL + "/"),
		})
		if err != nil {
			t.Fatalf("%s Download failed: %v", tc.name, err)
		}
		if string(resp.Body) != "pool-ok" {
			t.Fatalf("%s body=%q, want pool-ok", tc.name, resp.Body)
		}
		tc.dl.tlsClient.mu.RLock()
		if len(tc.dl.tlsClient.pool) != 1 {
			tc.dl.tlsClient.mu.RUnlock()
			t.Fatalf("%s expected 1 pooled client, got %d", tc.name, len(tc.dl.tlsClient.pool))
		}
		for k := range tc.dl.tlsClient.pool {
			if k.enableH3 != tc.wantH3 {
				tc.dl.tlsClient.mu.RUnlock()
				t.Fatalf("%s pool key enableH3=%v, want %v", tc.name, k.enableH3, tc.wantH3)
			}
		}
		tc.dl.tlsClient.mu.RUnlock()
	}

	// Directly verify tlsClientKey equality distinguishes enableH3=false vs enableH3=true.
	kOff := tlsClientKey{profileKey: "chrome_150", proxyKey: "direct", enableH3: false}
	kOn := tlsClientKey{profileKey: "chrome_150", proxyKey: "direct", enableH3: true}
	if kOff == kOn {
		t.Fatal("tlsClientKey must distinguish enableH3=false vs enableH3=true")
	}
}

func TestJA3VersionValidationSupportedVersionsAndTLS13Synthesis(t *testing.T) {
	t.Run("out_of_range_ja3_tls_version_rejected_eagerly", func(t *testing.T) {
		for _, ver := range []string{"1", "768", "773", "9999"} {
			ja3 := ver + ",4865-4866,0-10-11-13-16,29-23,0"
			if _, err := ParseJA3(ja3); !errors.Is(err, ErrInvalidFingerprint) {
				t.Errorf("ParseJA3(ver=%s) err=%v, want ErrInvalidFingerprint", ver, err)
			}
			if _, err := (CustomFingerprint{JA3: ja3}).BuildClientProfile(); !errors.Is(err, ErrInvalidFingerprint) {
				t.Errorf("BuildClientProfile(ver=%s) err=%v, want ErrInvalidFingerprint", ver, err)
			}
		}

		// Supported range 769..772 (TLS 1.0..1.3) parses cleanly.
		for _, ver := range []string{"769", "770", "771", "772"} {
			if _, err := ParseJA3(ver + ",4865-4866,0-10-11-13-16,29-23,0"); err != nil {
				t.Errorf("ParseJA3(ver=%s) unexpected err: %v", ver, err)
			}
		}
	})

	t.Run("invalid_supported_versions_rejected_eagerly", func(t *testing.T) {
		badCases := []struct {
			name     string
			versions []uint16
		}{
			{"ver_1", []uint16{1}},
			{"ssl_30", []uint16{768}},
			{"above_tls13", []uint16{773}},
			{"ver_9999", []uint16{9999}},
			{"mixed_valid_and_invalid", []uint16{utls.VersionTLS13, 768}},
			{"grease_only_single", []uint16{0x0a0a}},
			{"grease_only_multiple", []uint16{0x2a2a, 0x3a3a}},
		}
		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				fp := CustomFingerprint{
					JA3:               testChromeJA3,
					SupportedVersions: tc.versions,
				}
				if _, err := fp.BuildClientProfile(); !errors.Is(err, ErrInvalidFingerprint) {
					t.Fatalf("BuildClientProfile(%v) err=%v, want ErrInvalidFingerprint", tc.versions, err)
				}
				dl := NewDownloader(WithCustomFingerprint(fp))
				defer dl.Close()
				if !errors.Is(dl.Err(), ErrInvalidFingerprint) {
					t.Fatalf("NewDownloader.Err()=%v, want ErrInvalidFingerprint", dl.Err())
				}
			})
		}
	})

	t.Run("tls13_ja3_without_ext43_synthesizes_tls13_and_completes_handshake", func(t *testing.T) {
		var negotiatedVer uint16
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.TLS != nil {
				negotiatedVer = r.TLS.Version
			}
			_, _ = io.WriteString(w, "tls13-ok")
		}))
		srv.TLS = &cryptotls.Config{
			MinVersion: cryptotls.VersionTLS13,
		}
		srv.EnableHTTP2 = true
		srv.StartTLS()
		defer srv.Close()

		roots := certPoolFromServer(t, srv)

		cases := []struct {
			name string
			ja3  string
		}{
			{
				// TLSVersion=772, missing ext 43 (supported_versions), has ext 51 (key_share).
				name: "missing_ext43_with_ext51",
				ja3:  "772,4865-4866-4867-49195-49199,0-23-65281-10-11-35-16-5-13-51-45-21,29-23-24,0",
			},
			{
				// TLSVersion=772, missing BOTH ext 43 (supported_versions) and ext 51 (key_share).
				name: "missing_ext43_and_ext51",
				ja3:  "772,4865-4866-4867-49195-49199,0-23-65281-10-11-35-16-5-13-45-21,29-23-24,0",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				negotiatedVer = 0
				fp := CustomFingerprint{
					Name:     tc.name,
					JA3:      tc.ja3,
					AkamaiH2: testChromeH2,
					GREASE:   true,
				}
				cp, err := fp.BuildClientProfile()
				if err != nil {
					t.Fatalf("BuildClientProfile failed: %v", err)
				}
				spec, err := cp.GetClientHelloSpec()
				if err != nil {
					t.Fatalf("GetClientHelloSpec failed: %v", err)
				}
				hasSV, hasKS := false, false
				for _, ext := range spec.Extensions {
					switch ext.(type) {
					case *utls.SupportedVersionsExtension:
						hasSV = true
					case *utls.KeyShareExtension:
						hasKS = true
					}
				}
				if !hasSV || !hasKS {
					t.Fatalf("expected synthesized SupportedVersions (%v) and KeyShare (%v)", hasSV, hasKS)
				}

				dl := NewDownloader(
					WithCustomFingerprint(fp),
					WithRootCAs(roots),
				)
				defer dl.Close()

				resp, err := dl.Download(context.Background(), &anansi.Attempt{
					Request: anansi.NewRequest(srv.URL + "/tls13"),
				})
				if err != nil {
					t.Fatalf("TLS 1.3 Download failed: %v", err)
				}
				if string(resp.Body) != "tls13-ok" {
					t.Fatalf("body=%q, want tls13-ok", resp.Body)
				}
				if negotiatedVer != cryptotls.VersionTLS13 {
					t.Fatalf("negotiated TLS version=0x%04x, want TLS 1.3 (0x%04x)", negotiatedVer, cryptotls.VersionTLS13)
				}
			})
		}
	})
}

func TestGREASEExtensionCapAndPermuteExtensions(t *testing.T) {
	t.Run("three_grease_extensions_rejected_eagerly", func(t *testing.T) {
		// 2570 (0x0a0a), 6682 (0x1a1a), 10794 (0x2a2a) are 3 GREASE extension IDs.
		ja3ThreeGrease := "771,4865-4866-4867,2570-0-6682-10-11-13-16-43-51-10794,29-23,0"
		if _, err := ParseJA3(ja3ThreeGrease); !errors.Is(err, ErrInvalidFingerprint) {
			t.Fatalf("ParseJA3(3 GREASE) err=%v, want ErrInvalidFingerprint", err)
		}
		dl := NewDownloader(WithCustomFingerprint(CustomFingerprint{JA3: ja3ThreeGrease}))
		defer dl.Close()
		if !errors.Is(dl.Err(), ErrInvalidFingerprint) {
			t.Fatalf("NewDownloader(3 GREASE).Err()=%v, want ErrInvalidFingerprint", dl.Err())
		}
	})

	t.Run("non_boundary_grease_with_grease_enabled_caps_at_2_and_completes_handshake", func(t *testing.T) {
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "grease-ok")
		}))
		srv.EnableHTTP2 = true
		srv.StartTLS()
		defer srv.Close()

		roots := certPoolFromServer(t, srv)

		cases := []struct {
			name string
			ja3  string
		}{
			{
				// 1 middle GREASE extension (0x1a1a = 6682) + GREASE: true -> capped at 2.
				name: "one_middle_grease",
				ja3:  "771,4865-4866-4867-49195-49199,0-23-6682-65281-10-11-35-16-5-13-51-45-43-21,29-23-24,0",
			},
			{
				// 2 non-boundary GREASE extensions (0x1a1a = 6682, 0x2a2a = 10794) + GREASE: true -> kept at 2.
				name: "two_non_boundary_grease",
				ja3:  "771,4865-4866-4867-49195-49199,0-6682-23-65281-10-11-10794-35-16-5-13-51-45-43-21,29-23-24,0",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				fp := CustomFingerprint{
					Name:     tc.name,
					JA3:      tc.ja3,
					AkamaiH2: testChromeH2,
					GREASE:   true,
				}
				cp, err := fp.BuildClientProfile()
				if err != nil {
					t.Fatalf("BuildClientProfile failed: %v", err)
				}
				spec, err := cp.GetClientHelloSpec()
				if err != nil {
					t.Fatalf("GetClientHelloSpec failed: %v", err)
				}
				greaseCount := 0
				for _, ext := range spec.Extensions {
					if _, ok := ext.(*utls.UtlsGREASEExtension); ok {
						greaseCount++
					}
				}
				if greaseCount > 2 {
					t.Fatalf("GREASE extension count=%d, must be <= 2", greaseCount)
				}

				dl := NewDownloader(
					WithCustomFingerprint(fp),
					WithRootCAs(roots),
				)
				defer dl.Close()

				resp, err := dl.Download(context.Background(), &anansi.Attempt{
					Request: anansi.NewRequest(srv.URL + "/grease"),
				})
				if err != nil {
					t.Fatalf("Download with GREASE failed: %v", err)
				}
				if string(resp.Body) != "grease-ok" {
					t.Fatalf("body=%q, want grease-ok", resp.Body)
				}
			})
		}
	})

	t.Run("permute_extensions_wraps_base_profile_unconditionally", func(t *testing.T) {
		fp := CustomFingerprint{
			BaseProfile:       "brave_146",
			PermuteExtensions: true,
		}
		cp, err := fp.BuildClientProfile()
		if err != nil {
			t.Fatalf("BuildClientProfile(brave_146 + PermuteExtensions) failed: %v", err)
		}
		id := cp.GetClientHelloId()
		if id.Client != "Custom" || !id.RandomExtensionOrder || id.SpecFactory == nil {
			t.Fatalf("expected wrapped Custom ClientHelloID with SpecFactory, got %+v", id)
		}
		spec, err := cp.GetClientHelloSpec()
		if err != nil {
			t.Fatalf("GetClientHelloSpec failed: %v", err)
		}
		if len(spec.Extensions) == 0 {
			t.Fatal("expected non-empty shuffled extensions")
		}
	})
}
