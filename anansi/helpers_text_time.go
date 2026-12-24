package anansi

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const maxRelativeTimeValue = 100_000

// CleanText strips invisible format and control characters (zero-width spaces,
// bidi marks, BOM, soft hyphens, and non-whitespace ASCII control bytes) and
// normalizes NBSP, full-width spaces, and Unicode whitespace into collapsed
// single ASCII spaces trimmed at both ends.
func CleanText(s string) string {
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	pendingSpace, hasWritten := false, false
	for _, r := range s {
		if r == '\u00A0' || r == '\u3000' || unicode.IsSpace(r) {
			if hasWritten {
				pendingSpace = true
			}
			continue
		}
		if isInvisibleOrControlRune(r) {
			continue
		}
		if pendingSpace {
			b.WriteByte(' ')
			pendingSpace = false
		}
		b.WriteRune(r)
		hasWritten = true
	}
	return b.String()
}

func isInvisibleOrControlRune(r rune) bool {
	if unicode.IsSpace(r) {
		return false
	}
	return r < 0x20 || r == 0x7F || r == '\u00AD' || r == '\uFEFF' ||
		(r >= '\u200B' && r <= '\u200F') ||
		(r >= '\u202A' && r <= '\u202E') ||
		(r >= '\u2060' && r <= '\u2064') ||
		(r >= '\u2066' && r <= '\u2069')
}

type webTimeConfig struct {
	now    time.Time
	hasNow bool
	loc    *time.Location
}

// WebTimeOption configures ParseWebTime.
type WebTimeOption func(*webTimeConfig)

// WithWebTimeNow sets the reference "now" timestamp used when resolving
// relative expressions and yearless dates in ParseWebTime.
func WithWebTimeNow(now time.Time) WebTimeOption {
	return func(c *webTimeConfig) {
		c.now = now
		c.hasNow = !now.IsZero()
	}
}

// WithWebTimeLocation sets the target timezone applied to naive dates, Unix
// timestamps, and relative times parsed by ParseWebTime.
func WithWebTimeLocation(loc *time.Location) WebTimeOption {
	return func(c *webTimeConfig) { c.loc = loc }
}

var (
	webTimeTZLayouts = []string{
		time.RFC3339Nano, time.RFC1123Z, time.RFC1123, time.RFC822Z, time.RFC822,
	}
	webTimeLocalLayouts = []string{
		"2006-01-02T15:04:05", "2006-01-02T15:04",
		"2006-1-2 15:04:05", "2006-1-2 15:04",
		"2006/1/2 15:04:05", "2006/1/2 15:04",
		"2006.1.2 15:04:05", "2006.1.2 15:04",
		"2006-1-2", "2006/1/2", "2006.1.2",
	}
	reZHFullDate = regexp.MustCompile(`^(\d{4})年(\d{1,2})月(\d{1,2})[日号](?:\s*(\d{1,2}):(\d{2})(?::(\d{2}))?)?$`)
	reZHMonthDay = regexp.MustCompile(`^(\d{1,2})月(\d{1,2})[日号](?:\s*(\d{1,2}):(\d{2})(?::(\d{2}))?)?$`)
	reZHRelNum   = regexp.MustCompile(`^(\d+)\s*(秒|分钟|分|小时|时|天|日|周|星期|个月|月|年)前$`)
	reZHRelDay   = regexp.MustCompile(`^(今天|昨天|前天)(?:\s*(\d{1,2}):(\d{2})(?::(\d{2}))?)?$`)
	reENRelNum   = regexp.MustCompile(`^(a|an|\d+)\s+(secs?|seconds?|mins?|minutes?|hrs?|hours?|days?|weeks?|months?|years?)\s+ago$`)
	reENRelDay   = regexp.MustCompile(`^(today|yesterday)(?:\s+(\d{1,2}):(\d{2})(?::(\d{2}))?)?$`)
)

// ParseWebTime parses timestamps commonly found on web pages, including Unix
// seconds/milliseconds, RFC and ISO-like absolute dates, Chinese dates, and
// Chinese/English relative times, deterministically using opts.
func ParseWebTime(raw string, opts ...WebTimeOption) (time.Time, error) {
	s := CleanText(raw)
	if s == "" {
		return time.Time{}, errors.New("anansi: parse web time: empty input")
	}

	var cfg webTimeConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	now := cfg.now
	if !cfg.hasNow {
		now = time.Now()
	}
	loc := cfg.loc
	if loc == nil {
		if cfg.hasNow && now.Location() != nil {
			loc = now.Location()
		} else {
			loc = time.Local
		}
	}
	now = now.In(loc)

	if t, ok := parseUnixWebTime(s, loc); ok {
		return t, nil
	}
	for _, layout := range webTimeTZLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	for _, layout := range webTimeLocalLayouts {
		if t, err := time.ParseInLocation(layout, s, loc); err == nil {
			return t, nil
		}
	}
	if t, ok, err := parseChineseWebTime(s, now, loc); ok {
		return t, err
	}
	if t, ok, err := parseEnglishRelativeTime(s, now, loc); ok {
		return t, err
	}
	return time.Time{}, fmt.Errorf("anansi: parse web time %q: unsupported format", raw)
}

func parseUnixWebTime(s string, loc *time.Location) (time.Time, bool) {
	if len(s) != 10 && len(s) != 13 {
		return time.Time{}, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return time.Time{}, false
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	if len(s) == 10 {
		return time.Unix(v, 0).In(loc), true
	}
	return time.UnixMilli(v).In(loc), true
}

func parseChineseWebTime(s string, now time.Time, loc *time.Location) (time.Time, bool, error) {
	if s == "刚刚" {
		return now, true, nil
	}
	if m := reZHFullDate.FindStringSubmatch(s); m != nil {
		t, err := buildCheckedDate(m[1], m[2], m[3], m[4], m[5], m[6], loc)
		return t, true, err
	}
	if m := reZHMonthDay.FindStringSubmatch(s); m != nil {
		t, err := buildCheckedDate(strconv.Itoa(now.Year()), m[1], m[2], m[3], m[4], m[5], loc)
		return t, true, err
	}
	if m := reZHRelNum.FindStringSubmatch(s); m != nil {
		n, err := parseBoundedRelCount(m[1])
		if err != nil {
			return time.Time{}, true, err
		}
		return applyRelativeOffset(now, n, m[2]), true, nil
	}
	if m := reZHRelDay.FindStringSubmatch(s); m != nil {
		dayOffset := 0
		if m[1] == "昨天" {
			dayOffset = -1
		} else if m[1] == "前天" {
			dayOffset = -2
		}
		t, err := buildRelativeDay(now, dayOffset, m[2], m[3], m[4], loc)
		return t, true, err
	}
	return time.Time{}, false, nil
}

func parseEnglishRelativeTime(s string, now time.Time, loc *time.Location) (time.Time, bool, error) {
	lower := strings.ToLower(s)
	if lower == "just now" {
		return now, true, nil
	}
	if m := reENRelNum.FindStringSubmatch(lower); m != nil {
		n := 1
		if m[1] != "a" && m[1] != "an" {
			var err error
			n, err = parseBoundedRelCount(m[1])
			if err != nil {
				return time.Time{}, true, err
			}
		}
		return applyRelativeOffset(now, n, m[2]), true, nil
	}
	if m := reENRelDay.FindStringSubmatch(lower); m != nil {
		dayOffset := 0
		if m[1] == "yesterday" {
			dayOffset = -1
		}
		t, err := buildRelativeDay(now, dayOffset, m[2], m[3], m[4], loc)
		return t, true, err
	}
	return time.Time{}, false, nil
}

func parseBoundedRelCount(raw string) (int, error) {
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 || n > maxRelativeTimeValue {
		return 0, fmt.Errorf("anansi: parse web time: relative count %q out of range [0, %d]", raw, maxRelativeTimeValue)
	}
	return n, nil
}

func applyRelativeOffset(now time.Time, n int, unit string) time.Time {
	switch unit {
	case "秒", "sec", "secs", "second", "seconds":
		return now.Add(-time.Duration(n) * time.Second)
	case "分钟", "分", "min", "mins", "minute", "minutes":
		return now.Add(-time.Duration(n) * time.Minute)
	case "小时", "时", "hr", "hrs", "hour", "hours":
		return now.Add(-time.Duration(n) * time.Hour)
	case "天", "日", "day", "days":
		return now.AddDate(0, 0, -n)
	case "周", "星期", "week", "weeks":
		return now.AddDate(0, 0, -n*7)
	case "个月", "月", "month", "months":
		return now.AddDate(0, -n, 0)
	case "年", "year", "years":
		return now.AddDate(-n, 0, 0)
	default:
		return now
	}
}

func buildRelativeDay(now time.Time, dayOffset int, hStr, mStr, sStr string, loc *time.Location) (time.Time, error) {
	base := now.AddDate(0, 0, dayOffset)
	hour, minVal, sec, err := parseOptionalHMS(hStr, mStr, sStr)
	if err != nil {
		return time.Time{}, err
	}
	return time.Date(base.Year(), base.Month(), base.Day(), hour, minVal, sec, 0, loc), nil
}

func buildCheckedDate(yStr, moStr, dStr, hStr, mStr, sStr string, loc *time.Location) (time.Time, error) {
	year, err := strconv.Atoi(yStr)
	if err != nil {
		return time.Time{}, fmt.Errorf("anansi: parse web time: invalid year %q", yStr)
	}
	month, err := strconv.Atoi(moStr)
	if err != nil || month < 1 || month > 12 {
		return time.Time{}, fmt.Errorf("anansi: parse web time: invalid month %q", moStr)
	}
	day, err := strconv.Atoi(dStr)
	if err != nil || day < 1 || day > 31 {
		return time.Time{}, fmt.Errorf("anansi: parse web time: invalid day %q", dStr)
	}
	hour, minVal, sec, err := parseOptionalHMS(hStr, mStr, sStr)
	if err != nil {
		return time.Time{}, err
	}
	t := time.Date(year, time.Month(month), day, hour, minVal, sec, 0, loc)
	if t.Year() != year || int(t.Month()) != month || t.Day() != day {
		return time.Time{}, fmt.Errorf("anansi: parse web time: invalid calendar date %04d-%02d-%02d", year, month, day)
	}
	return t, nil
}

func parseOptionalHMS(hStr, mStr, sStr string) (int, int, int, error) {
	if hStr == "" {
		return 0, 0, 0, nil
	}
	hour, err := strconv.Atoi(hStr)
	if err != nil || hour < 0 || hour > 23 {
		return 0, 0, 0, fmt.Errorf("anansi: parse web time: invalid hour %q", hStr)
	}
	minVal, err := strconv.Atoi(mStr)
	if err != nil || minVal < 0 || minVal > 59 {
		return 0, 0, 0, fmt.Errorf("anansi: parse web time: invalid minute %q", mStr)
	}
	sec := 0
	if sStr != "" {
		sec, err = strconv.Atoi(sStr)
		if err != nil || sec < 0 || sec > 59 {
			return 0, 0, 0, fmt.Errorf("anansi: parse web time: invalid second %q", sStr)
		}
	}
	return hour, minVal, sec, nil
}

// RetryDo executes fn up to attempts times (minimum 1) with context-aware
// exponential backoff. It stops immediately on nil error, any non-retryable
// error per [IsRetryable] (including [FatalError], [ErrDrop], policy
// rejections, and closed-component errors), context cancellation, or the final
// attempt. Between attempts it honors RetryAfter(err) when present and
// positive, falling back to ExponentialBackoff(base, maxDur, attempt), and
// waits via SleepContext.
func RetryDo[T any](
	ctx context.Context,
	attempts int,
	base, maxDur time.Duration,
	fn func(ctx context.Context, attempt int) (T, error),
) (T, error) {
	var zero T
	if fn == nil {
		return zero, errors.New("anansi: retry function must not be nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if attempts < 1 {
		attempts = 1
	}

	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		val, err := fn(ctx, attempt)
		if err == nil {
			return val, nil
		}
		lastErr = err
		if !IsRetryable(err) || ctx.Err() != nil || attempt == attempts-1 {
			return zero, err
		}
		wait, ok := RetryAfter(err)
		if !ok {
			wait = ExponentialBackoff(base, maxDur, attempt)
		}
		if sleepErr := SleepContext(ctx, wait); sleepErr != nil {
			return zero, sleepErr
		}
	}
	return zero, lastErr
}
