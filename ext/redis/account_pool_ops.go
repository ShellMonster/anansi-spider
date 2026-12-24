package redis

import (
	"context"
	"fmt"
	"strconv"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// Report records execution feedback for an Account, applying monotonic global
// or per-host cooldowns, permanent bans, or invoking ReloginFunc outside the
// Redis script when NeedRelogin is set.
func (p *AccountPool) Report(ctx context.Context, outcome anansi.AccountOutcome) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.closed.Load() {
		return anansi.ErrAccountPoolClosed
	}
	if outcome.AccountID == "" {
		return nil
	}

	nowMs := p.clock().UnixMilli()
	normHost := anansi.CanonicalHost(outcome.Host)

	var cooldownUntilMs int64
	if outcome.Cooldown > 0 {
		cooldownUntilMs = nowMs + outcome.Cooldown.Milliseconds()
	}

	banFlag := 0
	if outcome.Ban {
		banFlag = 1
	}
	successFlag := 0
	if outcome.Success {
		successFlag = 1
	}
	needReloginFlag := 0
	if outcome.NeedRelogin {
		needReloginFlag = 1
	}
	hasReloginFn := 0
	if p.reloginFn != nil {
		hasReloginFn = 1
	}

	keys := []string{p.dataKey, p.stateKey, p.hostCDKey, p.seqKey}
	res, err := accountReportScript.Run(ctx, p.client, keys,
		outcome.AccountID,
		normHost,
		nowMs,
		banFlag,
		successFlag,
		cooldownUntilMs,
		needReloginFlag,
		hasReloginFn,
		p.reloginTTL.Milliseconds(),
	).StringSlice()
	if err != nil {
		return fmt.Errorf("anansi/redis: report account %q: %w", outcome.AccountID, err)
	}
	if len(res) == 0 || res[0] != "relogin" {
		return nil
	}
	if len(res) < 3 {
		return fmt.Errorf("anansi/redis: unexpected relogin response length %d", len(res))
	}

	reloginTok := res[1]
	acct, err := anansi.UnmarshalWire[anansi.Account]([]byte(res[2]))
	if err != nil {
		p.abortRelogin(ctx, outcome.AccountID, reloginTok)
		return fmt.Errorf("anansi/redis: unmarshal account %q for relogin: %w", outcome.AccountID, err)
	}
	if acct.ID == "" {
		acct.ID = outcome.AccountID
	}

	// Execute ReloginFunc completely outside any Redis lock/script.
	updated, reloginErr := p.reloginFn(ctx, acct.Clone())
	if reloginErr != nil {
		p.abortRelogin(ctx, outcome.AccountID, reloginTok)
		return reloginErr
	}

	refreshed := updated.Clone()
	if refreshed.ID == "" {
		refreshed.ID = outcome.AccountID
	}
	rawRefreshed, err := anansi.MarshalWire(refreshed)
	if err != nil {
		p.abortRelogin(ctx, outcome.AccountID, reloginTok)
		return fmt.Errorf("anansi/redis: marshal refreshed account %q: %w", outcome.AccountID, err)
	}

	finCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reloginFinishTimeout)
	defer cancel()

	finKeys := []string{p.dataKey, p.configKey, p.stateKey, p.hostCDKey}
	if err := accountReloginFinishScript.Run(finCtx, p.client, finKeys,
		outcome.AccountID,
		reloginTok,
		1, // success
		string(rawRefreshed),
		formatAccountConfig(refreshed),
		p.clock().UnixMilli(),
	).Err(); err != nil {
		return fmt.Errorf("anansi/redis: commit relogin for %q: %w", outcome.AccountID, err)
	}
	return nil
}

func (p *AccountPool) abortRelogin(ctx context.Context, accountID, reloginTok string) {
	finCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reloginFinishTimeout)
	defer cancel()
	finKeys := []string{p.dataKey, p.configKey, p.stateKey, p.hostCDKey}
	_ = accountReloginFinishScript.Run(finCtx, p.client, finKeys,
		accountID,
		reloginTok,
		0, // failure: only release relogin lock if token matches
		"",
		"",
		p.clock().UnixMilli(),
	).Err()
}

// Release releases an active exclusive AccountLease atomically in Lua if and
// only if lease.Token matches the current fencing token. Stale or unknown
// tokens leave the active lease untouched and return nil (matching
// anansi.MemoryAccountPool).
func (p *AccountPool) Release(ctx context.Context, lease anansi.AccountLease) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	} else {
		ctx = context.Background()
	}
	if p.closed.Load() {
		return anansi.ErrAccountPoolClosed
	}
	if lease.Account.ID == "" || lease.Token == "" {
		return nil
	}

	if err := accountReleaseScript.Run(ctx, p.client, []string{p.stateKey}, lease.Account.ID, lease.Token).Err(); err != nil {
		return fmt.Errorf("anansi/redis: release account %q: %w", lease.Account.ID, err)
	}
	return nil
}

func formatAccountConfig(a anansi.Account) string {
	return strconv.Itoa(a.MaxDailyUses) + "|" +
		strconv.FormatInt(a.UseInterval.Milliseconds(), 10) + "|" +
		strconv.FormatInt(a.UseJitter.Milliseconds(), 10) + "|" +
		strconv.Itoa(a.WorkHours[0]) + "|" +
		strconv.Itoa(a.WorkHours[1]) + "|" +
		strconv.FormatInt(a.ExclusiveTTL.Milliseconds(), 10)
}
