package testkit

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// ErrInjectedFault is a default sentinel error returned by fault helpers when
// no custom error is provided.
var ErrInjectedFault = errors.New("testkit: injected fault")

// CallFault returns a call-indexed fault predicate that returns err when call
// equals targetCall (1-based).
func CallFault(targetCall int64, err error) func(call int64) error {
	if err == nil {
		err = ErrInjectedFault
	}
	return func(call int64) error {
		if call == targetCall {
			return err
		}
		return nil
	}
}

// FirstNFault returns a call-indexed fault predicate that returns err for the
// first n calls (1..n).
func FirstNFault(n int64, err error) func(call int64) error {
	if err == nil {
		err = ErrInjectedFault
	}
	return func(call int64) error {
		if call <= n {
			return err
		}
		return nil
	}
}

// FaultyPipeline wraps an anansi.Pipeline with call counters and programmable
// error injection on WriteBatch and Close.
type FaultyPipeline struct {
	inner anansi.Pipeline

	mu      sync.RWMutex
	onWrite func(call int64, batch *anansi.ItemBatch) error
	onClose func(call int64) error

	writeCalls   atomic.Int64
	writtenRows  atomic.Int64
	failedWrites atomic.Int64
	closeCalls   atomic.Int64
}

var _ anansi.Pipeline = (*FaultyPipeline)(nil)

// NewFaultyPipeline wraps inner with fault injection and row/call counters.
func NewFaultyPipeline(inner anansi.Pipeline) *FaultyPipeline {
	return &FaultyPipeline{inner: inner}
}

func (p *FaultyPipeline) SetOnWrite(fn func(call int64, batch *anansi.ItemBatch) error) {
	p.mu.Lock()
	p.onWrite = fn
	p.mu.Unlock()
}

func (p *FaultyPipeline) SetOnClose(fn func(call int64) error) {
	p.mu.Lock()
	p.onClose = fn
	p.mu.Unlock()
}

func (p *FaultyPipeline) WriteCalls() int64   { return p.writeCalls.Load() }
func (p *FaultyPipeline) WrittenRows() int64  { return p.writtenRows.Load() }
func (p *FaultyPipeline) FailedWrites() int64 { return p.failedWrites.Load() }
func (p *FaultyPipeline) CloseCalls() int64   { return p.closeCalls.Load() }

func (p *FaultyPipeline) WriteBatch(ctx context.Context, batch *anansi.ItemBatch) error {
	call := p.writeCalls.Add(1)
	p.mu.RLock()
	hook := p.onWrite
	p.mu.RUnlock()
	if hook != nil {
		if err := hook(call, batch); err != nil {
			p.failedWrites.Add(1)
			return err
		}
	}
	if err := p.inner.WriteBatch(ctx, batch); err != nil {
		p.failedWrites.Add(1)
		return err
	}
	if batch != nil {
		p.writtenRows.Add(int64(batch.RowCount))
	}
	return nil
}

func (p *FaultyPipeline) Close() error {
	call := p.closeCalls.Add(1)
	p.mu.RLock()
	hook := p.onClose
	p.mu.RUnlock()
	if hook != nil {
		if err := hook(call); err != nil {
			return err
		}
	}
	return p.inner.Close()
}

// FaultyDownloader wraps an anansi.Downloader with call counters and
// programmable pre/post download hooks.
type FaultyDownloader struct {
	inner anansi.Downloader

	mu            sync.RWMutex
	onDownload    func(call int64, attempt *anansi.Attempt) error
	afterDownload func(call int64, attempt *anansi.Attempt, resp *anansi.Response, err error) (*anansi.Response, error)

	downloadCalls atomic.Int64
	closeCalls    atomic.Int64
}

var _ anansi.Downloader = (*FaultyDownloader)(nil)

// NewFaultyDownloader wraps inner with fault injection and call counting.
func NewFaultyDownloader(inner anansi.Downloader) *FaultyDownloader {
	return &FaultyDownloader{inner: inner}
}

func (d *FaultyDownloader) SetOnDownload(fn func(call int64, attempt *anansi.Attempt) error) {
	d.mu.Lock()
	d.onDownload = fn
	d.mu.Unlock()
}

func (d *FaultyDownloader) SetAfterDownload(fn func(call int64, attempt *anansi.Attempt, resp *anansi.Response, err error) (*anansi.Response, error)) {
	d.mu.Lock()
	d.afterDownload = fn
	d.mu.Unlock()
}

func (d *FaultyDownloader) DownloadCalls() int64 { return d.downloadCalls.Load() }
func (d *FaultyDownloader) CloseCalls() int64    { return d.closeCalls.Load() }

func (d *FaultyDownloader) Download(ctx context.Context, attempt *anansi.Attempt) (*anansi.Response, error) {
	call := d.downloadCalls.Add(1)
	d.mu.RLock()
	pre := d.onDownload
	post := d.afterDownload
	d.mu.RUnlock()
	if pre != nil {
		if err := pre(call, attempt); err != nil {
			return nil, err
		}
	}
	resp, err := d.inner.Download(ctx, attempt)
	if post != nil {
		return post(call, attempt, resp, err)
	}
	return resp, err
}

func (d *FaultyDownloader) Close() error {
	d.closeCalls.Add(1)
	return d.inner.Close()
}

// FaultyFilter wraps an anansi.Filter with call counters, key capture, and
// programmable error injection on ContainsBatch and AddBatch.
type FaultyFilter struct {
	inner anansi.Filter

	mu         sync.RWMutex
	onContains func(call int64, keys []string) error
	onAdd      func(call int64, keys []string) error
	addedKeys  []string

	containsCalls atomic.Int64
	addCalls      atomic.Int64
	closeCalls    atomic.Int64
}

var _ anansi.Filter = (*FaultyFilter)(nil)

// NewFaultyFilter wraps inner with fault injection and call counting.
func NewFaultyFilter(inner anansi.Filter) *FaultyFilter {
	return &FaultyFilter{inner: inner}
}

func (f *FaultyFilter) SetOnContains(fn func(call int64, keys []string) error) {
	f.mu.Lock()
	f.onContains = fn
	f.mu.Unlock()
}

func (f *FaultyFilter) SetOnAdd(fn func(call int64, keys []string) error) {
	f.mu.Lock()
	f.onAdd = fn
	f.mu.Unlock()
}

func (f *FaultyFilter) ContainsCalls() int64 { return f.containsCalls.Load() }
func (f *FaultyFilter) AddCalls() int64      { return f.addCalls.Load() }
func (f *FaultyFilter) CloseCalls() int64    { return f.closeCalls.Load() }

// AddedKeys returns a snapshot of all keys successfully passed to inner.AddBatch.
func (f *FaultyFilter) AddedKeys() []string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	cp := make([]string, len(f.addedKeys))
	copy(cp, f.addedKeys)
	return cp
}

func (f *FaultyFilter) ContainsBatch(ctx context.Context, keys []string) ([]bool, error) {
	call := f.containsCalls.Add(1)
	f.mu.RLock()
	hook := f.onContains
	f.mu.RUnlock()
	if hook != nil {
		if err := hook(call, keys); err != nil {
			return nil, err
		}
	}
	return f.inner.ContainsBatch(ctx, keys)
}

func (f *FaultyFilter) AddBatch(ctx context.Context, keys []string) error {
	call := f.addCalls.Add(1)
	f.mu.RLock()
	hook := f.onAdd
	f.mu.RUnlock()
	if hook != nil {
		if err := hook(call, keys); err != nil {
			return err
		}
	}
	if err := f.inner.AddBatch(ctx, keys); err != nil {
		return err
	}
	f.mu.Lock()
	f.addedKeys = append(f.addedKeys, keys...)
	f.mu.Unlock()
	return nil
}

func (f *FaultyFilter) Close() error {
	f.closeCalls.Add(1)
	return f.inner.Close()
}
