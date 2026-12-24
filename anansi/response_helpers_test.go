package anansi

import (
	"fmt"
	"sync"
	"testing"
)

func TestBoundedRegexCacheCapacityAndFIFO(t *testing.T) {
	regexCache.Reset()
	t.Cleanup(regexCache.Reset)

	const totalPatterns = maxRegexCacheEntries + 200
	resp := &Response{Body: []byte("item-0 item-511 item-700")}

	for i := range totalPatterns {
		pat := fmt.Sprintf(`item-%d`, i)
		if _, _, err := RegexFindFirst(resp, pat); err != nil {
			t.Fatalf("RegexFindFirst(%q) unexpected error: %v", pat, err)
		}
		if got := regexCache.Len(); got > maxRegexCacheEntries {
			t.Fatalf("regexCache.Len() = %d after %d patterns, exceeds cap %d", got, i+1, maxRegexCacheEntries)
		}
	}

	if got := regexCache.Len(); got != maxRegexCacheEntries {
		t.Fatalf("regexCache.Len() = %d, want %d", got, maxRegexCacheEntries)
	}

	// FIFO eviction: earliest 200 patterns must be evicted, newest 512 retained.
	if _, ok := regexCache.Get(`item-0`); ok {
		t.Fatal("expected oldest pattern item-0 to be evicted")
	}
	if _, ok := regexCache.Get(`item-199`); ok {
		t.Fatal("expected pattern item-199 to be evicted")
	}
	if _, ok := regexCache.Get(`item-200`); !ok {
		t.Fatal("expected pattern item-200 to remain cached")
	}
	if _, ok := regexCache.Get(fmt.Sprintf(`item-%d`, totalPatterns-1)); !ok {
		t.Fatalf("expected newest pattern item-%d to remain cached", totalPatterns-1)
	}
}

func TestBoundedRegexCacheConcurrentRace(t *testing.T) {
	regexCache.Reset()
	t.Cleanup(regexCache.Reset)

	resp := &Response{Body: []byte("tok-42 tok-128 tok-777")}

	const workers = 16
	const perWorker = 80
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			for i := range perWorker {
				pat := fmt.Sprintf(`tok-%d`, (workerID*perWorker+i)%700)
				if _, _, err := RegexFindFirst(resp, pat); err != nil {
					t.Errorf("RegexFindFirst(%q) error: %v", pat, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	if got := regexCache.Len(); got > maxRegexCacheEntries {
		t.Fatalf("regexCache.Len() = %d after concurrent load, exceeds cap %d", got, maxRegexCacheEntries)
	}
}
