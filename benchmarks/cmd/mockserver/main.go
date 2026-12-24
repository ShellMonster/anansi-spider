// Command mockserver runs a deterministic, zero-jitter local HTTP server
// serving identical HTML (~24 KiB) and JSON (~10 KiB) benchmark fixtures to all
// crawler runners (anansi-spider, Colly, and Python feapder).
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ShellMonster/anansi-spider/benchmarks/fixture"
)

type precomputedStore struct {
	pages      int
	indexRaw   []byte
	indexGzip  []byte
	pagesRaw   [][]byte
	pagesGzip  [][]byte
	apiRaw     [][]byte
	apiGzip    [][]byte
	enableGzip bool
}

func newPrecomputedStore(pages int, enableGzip bool) *precomputedStore {
	s := &precomputedStore{
		pages:      pages,
		indexRaw:   fixture.IndexHTML(pages),
		pagesRaw:   make([][]byte, pages),
		apiRaw:     make([][]byte, pages),
		enableGzip: enableGzip,
	}
	if enableGzip {
		s.indexGzip = gzipBytes(s.indexRaw)
		s.pagesGzip = make([][]byte, pages)
		s.apiGzip = make([][]byte, pages)
	}
	for i := range pages {
		s.pagesRaw[i] = fixture.PageHTML(i, pages)
		s.apiRaw[i] = fixture.APIJSON(i, pages)
		if enableGzip {
			s.pagesGzip[i] = gzipBytes(s.pagesRaw[i])
			s.apiGzip[i] = gzipBytes(s.apiRaw[i])
		}
	}
	return s
}

func gzipBytes(src []byte) []byte {
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	_, _ = gw.Write(src)
	_ = gw.Close()
	return buf.Bytes()
}

func (s *precomputedStore) writePayload(w http.ResponseWriter, r *http.Request, contentType string, raw, gz []byte) {
	w.Header().Set("Content-Type", contentType)
	if s.enableGzip && len(gz) > 0 && strings.Contains(strings.ToLower(r.Header.Get("Accept-Encoding")), "gzip") {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(gz)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func main() {
	addr := flag.String("addr", "127.0.0.1:0", "TCP listen address")
	pages := flag.Int("pages", fixture.DefaultPages, "number of deterministic /page/{id} pages to serve")
	enableGzip := flag.Bool("gzip", false, "serve pre-compressed gzip responses when client sends Accept-Encoding: gzip")
	flag.Parse()

	if *pages <= 0 {
		fmt.Fprintln(os.Stderr, "mockserver: -pages must be > 0")
		os.Exit(1)
	}

	store := newPrecomputedStore(*pages, *enableGzip)

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/index", func(w http.ResponseWriter, r *http.Request) {
		store.writePayload(w, r, "text/html; charset=utf-8", store.indexRaw, store.indexGzip)
	})
	mux.HandleFunc("/page/", func(w http.ResponseWriter, r *http.Request) {
		idStr := strings.TrimPrefix(r.URL.Path, "/page/")
		id, err := strconv.Atoi(idStr)
		if err != nil || id < 0 || id >= store.pages {
			http.NotFound(w, r)
			return
		}
		var gz []byte
		if store.enableGzip {
			gz = store.pagesGzip[id]
		}
		store.writePayload(w, r, "text/html; charset=utf-8", store.pagesRaw[id], gz)
	})
	mux.HandleFunc("/api/item/", func(w http.ResponseWriter, r *http.Request) {
		idStr := strings.TrimPrefix(r.URL.Path, "/api/item/")
		id, err := strconv.Atoi(idStr)
		if err != nil || id < 0 || id >= store.pages {
			http.NotFound(w, r)
			return
		}
		var gz []byte
		if store.enableGzip {
			gz = store.apiGzip[id]
		}
		store.writePayload(w, r, "application/json; charset=utf-8", store.apiRaw[id], gz)
	})

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "mockserver: listen %s: %v\n", *addr, err)
		os.Exit(1)
	}

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	// Print bound base URL immediately on stdout for benchmark orchestrators.
	fmt.Printf("http://%s\n", ln.Addr().String())
	_ = os.Stdout.Sync()

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	select {
	case <-sigCh:
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			fmt.Fprintf(os.Stderr, "mockserver: serve error: %v\n", err)
			os.Exit(1)
		}
	}
}
