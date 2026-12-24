package anansi

import (
	"context"
	"time"
)

func (p *MemoryAccountPool) accountBlockWaitLocked(st *accountState, normHost string, now, nowLoc time.Time) (time.Duration, bool) {
	var maxWait time.Duration

	// 1. Active exclusive lease.
	if st.leaseToken != "" && now.Before(st.leaseExpiresAt) {
		if w := st.leaseExpiresAt.Sub(now); w > maxWait {
			maxWait = w
		}
	}

	// 2. Global cooldown.
	if now.Before(st.cooldownUntil) {
		if w := st.cooldownUntil.Sub(now); w > maxWait {
			maxWait = w
		}
	}

	// 3. Per-host cooldown.
	if normHost != "" {
		if until, ok := st.hostCooldowns[normHost]; ok {
			if now.Before(until) {
				if w := until.Sub(now); w > maxWait {
					maxWait = w
				}
			} else {
				delete(st.hostCooldowns, normHost)
			}
		}
	}

	// 4. UseInterval + jitter pacing.
	if now.Before(st.nextAvailableAt) {
		if w := st.nextAvailableAt.Sub(now); w > maxWait {
			maxWait = w
		}
	}

	// 5. Daily usage limit -> available at next midnight in configured location.
	if st.acct.MaxDailyUses > 0 && st.dailyUses >= st.acct.MaxDailyUses {
		nextDay := time.Date(nowLoc.Year(), nowLoc.Month(), nowLoc.Day()+1, 0, 0, 0, 0, p.loc)
		if w := nextDay.Sub(nowLoc); w > maxWait {
			maxWait = w
		}
	}

	// 6. Optional WorkHours window [start, end).
	if w, outside := WorkHoursWait(st.acct.WorkHours, nowLoc); outside && w > maxWait {
		maxWait = w
	}

	if maxWait > 0 {
		return maxWait, true
	}
	return 0, false
}

// WorkHoursWait reports whether nowLoc falls outside the [startHour, endHour)
// active window wh (supporting overnight wrap-around windows such as [22, 6)).
// When outside, it returns the positive duration until the next window start
// and true; when active or unconfigured ([0, 0] / start == end / invalid), it
// returns (0, false).
func WorkHoursWait(wh [2]int, nowLoc time.Time) (time.Duration, bool) {
	start, end := wh[0], wh[1]
	if start == end {
		return 0, false
	}
	if start < 0 || start >= 24 || end < 0 || end > 24 {
		return 0, false
	}

	hour := nowLoc.Hour()
	var active bool
	if start < end {
		active = hour >= start && hour < end
	} else {
		// Overnight wrap-around window, e.g. [22, 6).
		active = hour >= start || hour < end
	}
	if active {
		return 0, false
	}

	nextStart := time.Date(nowLoc.Year(), nowLoc.Month(), nowLoc.Day(), start, 0, 0, 0, nowLoc.Location())
	if !nextStart.After(nowLoc) {
		nextStart = nextStart.AddDate(0, 0, 1)
	}
	return nextStart.Sub(nowLoc), true
}

// Report records execution feedback for an Account, applying cooldowns,
// permanent bans, or invoking ReloginFunc when NeedRelogin is set.
func (p *MemoryAccountPool) Report(ctx context.Context, outcome AccountOutcome) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if outcome.AccountID == "" {
		return nil
	}

	now := p.now()
	normHost := canonicalHost(outcome.Host)

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrAccountPoolClosed
	}
	st, ok := p.byID[outcome.AccountID]
	if !ok {
		p.mu.Unlock()
		return nil
	}

	if outcome.Ban {
		st.banned = true
		st.leaseToken = ""
		st.leaseExpiresAt = time.Time{}
		p.mu.Unlock()
		return nil
	}

	if outcome.Cooldown > 0 {
		until := now.Add(outcome.Cooldown)
		if normHost != "" {
			if cur, exists := st.hostCooldowns[normHost]; !exists || until.After(cur) {
				pruneAccountHostCooldownsLocked(st.hostCooldowns, now)
				st.hostCooldowns[normHost] = until
			}
		} else if until.After(st.cooldownUntil) {
			st.cooldownUntil = until
		}
	}

	if !outcome.NeedRelogin {
		p.mu.Unlock()
		return nil
	}

	if p.reloginFn == nil {
		st.needsRelogin = true
		p.mu.Unlock()
		return nil
	}

	if st.relogging {
		p.mu.Unlock()
		return nil
	}

	origID := st.acct.ID
	st.relogging = true
	acctCopy := st.acct.Clone()
	reloginFn := p.reloginFn
	p.mu.Unlock()

	updated, err := reloginFn(ctx, acctCopy)

	p.mu.Lock()
	defer p.mu.Unlock()
	st.relogging = false
	if p.closed {
		if err != nil {
			return err
		}
		return ErrAccountPoolClosed
	}
	if p.byID[origID] != st {
		return err
	}
	if err != nil {
		if !st.banned {
			st.reloginFailures++
			backoff := ExponentialBackoff(defaultReloginRetryCooldown, maxReloginRetryCooldown, st.reloginFailures-1)
			if until := p.now().Add(backoff); until.After(st.cooldownUntil) {
				st.cooldownUntil = until
			}
		}
		return err
	}
	if st.banned {
		return nil
	}
	refreshed := updated.Clone()
	refreshed.ID = origID
	st.acct = refreshed
	st.needsRelogin = false
	st.reloginFailures = 0
	st.cooldownUntil = time.Time{}
	clear(st.hostCooldowns)
	return nil
}
