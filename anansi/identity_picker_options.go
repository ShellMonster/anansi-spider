package anansi

import (
	"strings"
	"time"
)

const (
	defaultProfileSessionTTL  = 30 * time.Minute
	defaultProfileMaxSessions = 4096
	defaultAcceptCHMaxOrigins = 2048
)

// ProfilePickerOption configures a ProfilePicker.
type ProfilePickerOption func(*profilePickerConfig)

type profilePickerConfig struct {
	sessionTTL       time.Duration
	maxSessions      int
	perRequestRandom bool
	categories       []BrowserCategory
	osFilter         []string
	osFilterSet      bool
	customProfiles   []BrowserProfile
	acceptLanguage   string
	clock            func() time.Time
	randIntN         func(int) int
}

// WithSessionTTL configures how long a session-sticky (proxyID, host) binding
// remains pinned to the same BrowserProfile. Defaults to 30m.
func WithSessionTTL(d time.Duration) ProfilePickerOption {
	return func(c *profilePickerConfig) {
		if d > 0 {
			c.sessionTTL = d
		}
	}
}

// WithMaxSessions sets the maximum number of (proxyID, host) sticky sessions
// cached in the bounded LRU table. Defaults to 4096.
func WithMaxSessions(n int) ProfilePickerOption {
	return func(c *profilePickerConfig) {
		if n > 0 {
			c.maxSessions = n
		}
	}
}

// WithPerRequestRandom switches ProfilePicker from session-sticky mode to
// weighted per-request random profile selection.
func WithPerRequestRandom(enabled bool) ProfilePickerOption {
	return func(c *profilePickerConfig) {
		c.perRequestRandom = enabled
	}
}

// WithBrowserCategories selects which built-in profile categories participate
// in selection.
func WithBrowserCategories(cats ...BrowserCategory) ProfilePickerOption {
	return func(c *profilePickerConfig) {
		c.categories = append(c.categories, cats...)
	}
}

// WithOS explicitly overrides OS filtering (e.g. "windows", "macos", "linux",
// "android", "ios", or "*" for all OSes). When omitted, desktop browser pools
// align to runtime.GOOS by default so browser headers match TCP TTL/window.
func WithOS(osNames ...string) ProfilePickerOption {
	return func(c *profilePickerConfig) {
		c.osFilterSet = true
		for _, osName := range osNames {
			if norm := normalizeProfileOS(osName); norm != "" {
				c.osFilter = append(c.osFilter, norm)
			}
		}
	}
}

// WithProfiles supplies a custom pool of BrowserProfiles instead of the
// built-in pools.
func WithProfiles(profiles ...BrowserProfile) ProfilePickerOption {
	return func(c *profilePickerConfig) {
		for _, p := range profiles {
			c.customProfiles = append(c.customProfiles, p.Clone())
		}
	}
}

// WithAcceptLanguage overrides the Accept-Language header stamped on all
// profiles selected by this ProfilePicker.
func WithAcceptLanguage(lang string) ProfilePickerOption {
	return func(c *profilePickerConfig) {
		c.acceptLanguage = strings.TrimSpace(lang)
	}
}

// WithProfileClock overrides the clock used for sticky session TTLs.
func WithProfileClock(fn func() time.Time) ProfilePickerOption {
	return func(c *profilePickerConfig) {
		if fn != nil {
			c.clock = fn
		}
	}
}

// WithProfileRand overrides the random integer source [0, n) used for weighted
// profile selection.
func WithProfileRand(fn func(int) int) ProfilePickerOption {
	return func(c *profilePickerConfig) {
		if fn != nil {
			c.randIntN = fn
		}
	}
}
