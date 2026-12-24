package selector

import (
	"fmt"
	"regexp"

	"github.com/PuerkitoBio/goquery"
	"github.com/ShellMonster/anansi-spider/internal/ringcache"
	"github.com/andybalholm/cascadia"
)

const (
	maxRegexCacheSize = 512
	maxCSSCacheSize   = 512
)

var (
	regexCache = ringcache.New[*regexp.Regexp](maxRegexCacheSize)
	cssCache   = ringcache.New[goquery.Matcher](maxCSSCacheSize)
)

func compileCachedRegex(pattern string) (*regexp.Regexp, error) {
	return compileRegexWithCache(regexCache, pattern)
}

func compileRegexWithCache(cache *ringcache.Cache[*regexp.Regexp], pattern string) (*regexp.Regexp, error) {
	if re, ok := cache.Get(pattern); ok {
		return re, nil
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, fmt.Errorf("selector: compile regex %q: %w", pattern, err)
	}
	return cache.Put(pattern, re), nil
}

func compileCachedCSS(query string) (goquery.Matcher, bool) {
	return compileCSSWithCache(cssCache, query)
}

func compileCSSWithCache(cache *ringcache.Cache[goquery.Matcher], query string) (goquery.Matcher, bool) {
	if m, ok := cache.Get(query); ok {
		return m, true
	}
	sel, err := cascadia.Compile(query)
	if err != nil {
		return nil, false
	}
	return cache.Put(query, sel), true
}
