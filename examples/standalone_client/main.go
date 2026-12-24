package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

type productResponse struct {
	SKU   string  `json:"sku"`
	Title string  `json:"title"`
	Price float64 `json:"price"`
}

func startLocalCatalogServer() (string, func(context.Context) error, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}

	var calls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/api/products/", func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		sku := strings.TrimPrefix(r.URL.Path, "/api/products/")

		// Simulate an HTTP 200 WAF soft-block on the second call so callers can
		// observe ResponseClassifierMiddleware + SessionPool retirement + retry.
		if n == 2 {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "<html><body>WAF CHALLENGE: verify session</body></html>")
			return
		}

		http.SetCookie(w, &http.Cookie{Name: "catalog_sid", Value: fmt.Sprintf("sess-%d", n), Path: "/"})
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = fmt.Fprintf(w, `{"sku":%q,"title":"Anansi Widget %s","price":%.2f}`, sku, sku, 19.99+float64(n))
	})

	srv := &http.Server{Handler: mux}
	go func() {
		_ = srv.Serve(ln)
	}()
	return "http://" + ln.Addr().String(), srv.Shutdown, nil
}

func main() {
	baseURL := flag.String("base-url", "", "optional target API base URL (defaults to built-in local demo server)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	targetBase := strings.TrimRight(*baseURL, "/")
	useLocalDemo := targetBase == ""
	if useLocalDemo {
		var shutdownSrv func(context.Context) error
		var err error
		targetBase, shutdownSrv, err = startLocalCatalogServer()
		if err != nil {
			logger.Error("failed to start local demo server", slog.Any("err", err))
			os.Exit(1)
		}
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = shutdownSrv(ctx)
		}()
	}

	// SafeDialer blocks private networks, cloud metadata endpoints (169.254.169.254),
	// and loopback by default. For the built-in local demo server we explicitly
	// opt into loopback while keeping private/link-local protections active.
	var dialerOpts []anansi.SafeDialerOption
	if useLocalDemo {
		dialerOpts = append(dialerOpts, anansi.WithAllowLoopback(true))
	}
	safeDialer := anansi.NewSafeDialer(dialerOpts...)

	dl := anansi.NewHTTPDownloader(
		anansi.WithSafeDialer(safeDialer),
		anansi.WithCookies(true),
		anansi.WithRequestTimeout(10*time.Second),
	)
	defer dl.Close()

	picker := anansi.NewProfilePicker(
		anansi.WithSessionTTL(15*time.Minute),
		anansi.WithMaxSessions(256),
	)
	breaker := anansi.NewHostBreaker(
		anansi.WithBreakerBase(100*time.Millisecond),
		anansi.WithBreakerMax(2*time.Second),
	)
	sessionPool := anansi.NewSessionPool(
		anansi.WithSessionMaxErrors(2),
		anansi.WithSessionPoolTTL(15*time.Minute),
		anansi.WithSessionEvictors(dl, picker),
	)
	defer sessionPool.Close()

	classifyWAF := anansi.ResponseClassifierMiddleware(func(_ context.Context, _ *anansi.Request, resp *anansi.Response) error {
		if strings.Contains(string(resp.Body), "WAF CHALLENGE") {
			return anansi.SoftBlock(
				"waf interstitial",
				anansi.WithSoftBlockStatus(resp.StatusCode),
				anansi.WithSoftBlockCooldown(20*time.Millisecond),
			)
		}
		return nil
	})

	client, err := anansi.NewClient(
		anansi.WithClientDownloader(dl),
		anansi.WithClientSessionPool(sessionPool),
		anansi.WithClientMiddlewares(
			anansi.IdentityMiddleware(picker),
			anansi.BreakerMiddleware(breaker),
			classifyWAF,
		),
		anansi.WithClientTimeout(10*time.Second),
		anansi.WithClientMaxRetries(2),
		anansi.WithClientRetryBackoff(20*time.Millisecond),
	)
	if err != nil {
		logger.Error("failed to construct client", slog.Any("err", err))
		os.Exit(1)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for _, sku := range []string{"SKU-101", "SKU-102", "SKU-103"} {
		resp, err := client.Get(ctx, targetBase+"/api/products/"+sku)
		if err != nil {
			logger.Error("request failed", slog.String("sku", sku), slog.Any("err", err))
			os.Exit(1)
		}
		product, decErr := resp.JSON[productResponse]()
		_ = resp.Close()
		if decErr != nil {
			logger.Error("json decode failed", slog.String("sku", sku), slog.Any("err", decErr))
			os.Exit(1)
		}
		fmt.Printf("Fetched %s: %s ($%.2f)\n", product.SKU, product.Title, product.Price)
	}
}
