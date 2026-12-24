package testkit

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// FaultyFrontier wraps an anansi.Frontier with atomic call counters and
// programmable pre/post-call fault hooks for deterministic E2E chaos testing.
// It implements anansi.CountingFrontier ONLY when the wrapped inner Frontier
// implements anansi.CountingFrontier (F-13).
type FaultyFrontier interface {
	anansi.Frontier
	SetOnPush(fn func(call int64, reqs []*anansi.Request) error)
	SetOnPop(fn func(call int64, params anansi.PopParams) error)
	SetOnExtend(fn func(call int64, leases []anansi.Lease, ttl time.Duration) error)
	SetOnAck(fn func(call int64, leases []anansi.Lease) error)
	SetAfterAck(fn func(call int64, leases []anansi.Lease, err error))
	SetOnNack(fn func(call int64, decisions []anansi.NackDecision) error)
	SetOnCooldown(fn func(call int64, bucketKey string, until time.Time) error)
	SetOnStats(fn func(call int64) error)
	PushCalls() int64
	PopCalls() int64
	ExtendCalls() int64
	AckCalls() int64
	NackCalls() int64
	CooldownCalls() int64
	StatsCalls() int64
	CloseCalls() int64
}

type faultyFrontierBase struct {
	inner anansi.Frontier

	mu         sync.RWMutex
	onPush     func(call int64, reqs []*anansi.Request) error
	onPop      func(call int64, params anansi.PopParams) error
	onExtend   func(call int64, leases []anansi.Lease, ttl time.Duration) error
	onAck      func(call int64, leases []anansi.Lease) error
	afterAck   func(call int64, leases []anansi.Lease, err error)
	onNack     func(call int64, decisions []anansi.NackDecision) error
	onCooldown func(call int64, bucketKey string, until time.Time) error
	onStats    func(call int64) error

	pushCalls     atomic.Int64
	popCalls      atomic.Int64
	extendCalls   atomic.Int64
	ackCalls      atomic.Int64
	nackCalls     atomic.Int64
	cooldownCalls atomic.Int64
	statsCalls    atomic.Int64
	closeCalls    atomic.Int64
}

type countingFaultyFrontier struct {
	*faultyFrontierBase
	counting anansi.CountingFrontier
}

var (
	_ FaultyFrontier          = (*faultyFrontierBase)(nil)
	_ FaultyFrontier          = (*countingFaultyFrontier)(nil)
	_ anansi.CountingFrontier = (*countingFaultyFrontier)(nil)
)

// NewFaultyFrontier wraps inner with fault injection and call counting.
// The returned wrapper implements anansi.CountingFrontier if and only if inner
// implements anansi.CountingFrontier.
func NewFaultyFrontier(inner anansi.Frontier) FaultyFrontier {
	base := &faultyFrontierBase{inner: inner}
	if cf, ok := inner.(anansi.CountingFrontier); ok {
		return &countingFaultyFrontier{
			faultyFrontierBase: base,
			counting:           cf,
		}
	}
	return base
}

func (f *faultyFrontierBase) SetOnPush(fn func(call int64, reqs []*anansi.Request) error) {
	f.mu.Lock()
	f.onPush = fn
	f.mu.Unlock()
}

func (f *faultyFrontierBase) SetOnPop(fn func(call int64, params anansi.PopParams) error) {
	f.mu.Lock()
	f.onPop = fn
	f.mu.Unlock()
}

func (f *faultyFrontierBase) SetOnExtend(fn func(call int64, leases []anansi.Lease, ttl time.Duration) error) {
	f.mu.Lock()
	f.onExtend = fn
	f.mu.Unlock()
}

func (f *faultyFrontierBase) SetOnAck(fn func(call int64, leases []anansi.Lease) error) {
	f.mu.Lock()
	f.onAck = fn
	f.mu.Unlock()
}

func (f *faultyFrontierBase) SetAfterAck(fn func(call int64, leases []anansi.Lease, err error)) {
	f.mu.Lock()
	f.afterAck = fn
	f.mu.Unlock()
}

func (f *faultyFrontierBase) SetOnNack(fn func(call int64, decisions []anansi.NackDecision) error) {
	f.mu.Lock()
	f.onNack = fn
	f.mu.Unlock()
}

func (f *faultyFrontierBase) SetOnCooldown(fn func(call int64, bucketKey string, until time.Time) error) {
	f.mu.Lock()
	f.onCooldown = fn
	f.mu.Unlock()
}

func (f *faultyFrontierBase) SetOnStats(fn func(call int64) error) {
	f.mu.Lock()
	f.onStats = fn
	f.mu.Unlock()
}

func (f *faultyFrontierBase) PushCalls() int64     { return f.pushCalls.Load() }
func (f *faultyFrontierBase) PopCalls() int64      { return f.popCalls.Load() }
func (f *faultyFrontierBase) ExtendCalls() int64   { return f.extendCalls.Load() }
func (f *faultyFrontierBase) AckCalls() int64      { return f.ackCalls.Load() }
func (f *faultyFrontierBase) NackCalls() int64     { return f.nackCalls.Load() }
func (f *faultyFrontierBase) CooldownCalls() int64 { return f.cooldownCalls.Load() }
func (f *faultyFrontierBase) StatsCalls() int64    { return f.statsCalls.Load() }
func (f *faultyFrontierBase) CloseCalls() int64    { return f.closeCalls.Load() }

func (f *faultyFrontierBase) PushBatch(ctx context.Context, reqs []*anansi.Request) error {
	call := f.pushCalls.Add(1)
	f.mu.RLock()
	hook := f.onPush
	f.mu.RUnlock()
	if hook != nil {
		if err := hook(call, reqs); err != nil {
			return err
		}
	}
	return f.inner.PushBatch(ctx, reqs)
}

func (f *countingFaultyFrontier) PushBatchWithCount(ctx context.Context, reqs []*anansi.Request) (int, error) {
	call := f.pushCalls.Add(1)
	f.mu.RLock()
	hook := f.onPush
	f.mu.RUnlock()
	if hook != nil {
		if err := hook(call, reqs); err != nil {
			return 0, err
		}
	}
	return f.counting.PushBatchWithCount(ctx, reqs)
}

func (f *faultyFrontierBase) PopBatch(ctx context.Context, params anansi.PopParams) ([]anansi.Lease, error) {
	call := f.popCalls.Add(1)
	f.mu.RLock()
	hook := f.onPop
	f.mu.RUnlock()
	if hook != nil {
		if err := hook(call, params); err != nil {
			return nil, err
		}
	}
	return f.inner.PopBatch(ctx, params)
}

func (f *faultyFrontierBase) ExtendBatch(ctx context.Context, leases []anansi.Lease, ttl time.Duration) error {
	call := f.extendCalls.Add(1)
	f.mu.RLock()
	hook := f.onExtend
	f.mu.RUnlock()
	if hook != nil {
		if err := hook(call, leases, ttl); err != nil {
			return err
		}
	}
	return f.inner.ExtendBatch(ctx, leases, ttl)
}

func (f *faultyFrontierBase) AckBatch(ctx context.Context, leases []anansi.Lease) error {
	call := f.ackCalls.Add(1)
	f.mu.RLock()
	hook := f.onAck
	after := f.afterAck
	f.mu.RUnlock()
	if hook != nil {
		if err := hook(call, leases); err != nil {
			if after != nil {
				after(call, leases, err)
			}
			return err
		}
	}
	err := f.inner.AckBatch(ctx, leases)
	if after != nil {
		after(call, leases, err)
	}
	return err
}

func (f *faultyFrontierBase) NackBatch(ctx context.Context, decisions []anansi.NackDecision) error {
	call := f.nackCalls.Add(1)
	f.mu.RLock()
	hook := f.onNack
	f.mu.RUnlock()
	if hook != nil {
		if err := hook(call, decisions); err != nil {
			return err
		}
	}
	return f.inner.NackBatch(ctx, decisions)
}

func (f *faultyFrontierBase) CooldownBucket(ctx context.Context, bucketKey string, until time.Time) error {
	call := f.cooldownCalls.Add(1)
	f.mu.RLock()
	hook := f.onCooldown
	f.mu.RUnlock()
	if hook != nil {
		if err := hook(call, bucketKey, until); err != nil {
			return err
		}
	}
	return f.inner.CooldownBucket(ctx, bucketKey, until)
}

func (f *faultyFrontierBase) Stats(ctx context.Context) (anansi.FrontierStats, error) {
	call := f.statsCalls.Add(1)
	f.mu.RLock()
	hook := f.onStats
	f.mu.RUnlock()
	if hook != nil {
		if err := hook(call); err != nil {
			return anansi.FrontierStats{}, err
		}
	}
	return f.inner.Stats(ctx)
}

func (f *faultyFrontierBase) Close() error {
	f.closeCalls.Add(1)
	return f.inner.Close()
}
