package anansi

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ShellMonster/anansi-spider/internal/deltahash"
)

const defaultDeltaTTL = 7 * 24 * time.Hour

// DeltaPipelineOption configures a DeltaPipeline.
type DeltaPipelineOption func(*DeltaPipeline)

// WithDeltaTTL sets the FreshnessStore TTL for recorded row content hashes.
// Defaults to 7 days.
func WithDeltaTTL(d time.Duration) DeltaPipelineOption {
	return func(p *DeltaPipeline) {
		if d > 0 {
			p.ttl = d
		}
	}
}

// WithDeltaKeyPrefix sets an optional prefix prepended to every row identity
// key stored in FreshnessStore.
func WithDeltaKeyPrefix(prefix string) DeltaPipelineOption {
	return func(p *DeltaPipeline) {
		p.keyPrefix = prefix
	}
}

// WithDeltaOnStoreError registers a callback invoked when FreshnessStore Get
// or Set fails. DeltaPipeline fails open on store errors so items are never
// silently dropped during transient store outages.
func WithDeltaOnStoreError(fn func(error)) DeltaPipelineOption {
	return func(p *DeltaPipeline) {
		p.onStoreError = fn
	}
}

// DeltaPipeline wraps a downstream Pipeline and suppresses unchanged rows by
// comparing canonical type-tagged row content hashes against a FreshnessStore.
//
// FreshnessStore entries are updated strictly AFTER downstream.WriteBatch
// succeeds so failed writes are always re-attempted on retry. Close uses
// non-owning semantics and does not close downstream or store.
type DeltaPipeline struct {
	downstream   Pipeline
	store        FreshnessStore
	ttl          time.Duration
	keyPrefix    string
	onStoreError func(error)
	closed       atomic.Bool
}

var _ Pipeline = (*DeltaPipeline)(nil)

// NewDeltaPipeline constructs a DeltaPipeline delegating changed rows to
// downstream and tracking row content hashes in store.
func NewDeltaPipeline(downstream Pipeline, store FreshnessStore, opts ...DeltaPipelineOption) *DeltaPipeline {
	p := &DeltaPipeline{
		downstream: downstream,
		store:      store,
		ttl:        defaultDeltaTTL,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p
}

type deltaChangedRow struct {
	rowIdx      int
	rowKey      string
	contentHash string
	existing    *FreshnessEntry
}

// WriteBatch filters unchanged rows from batch, compacts changed rows into a
// delta ItemBatch, writes to downstream, and only persists updated content
// hashes after downstream.WriteBatch returns nil.
func (p *DeltaPipeline) WriteBatch(ctx context.Context, batch *ItemBatch) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if p.closed.Load() {
		return ErrPipelineClosed
	}
	if batch == nil || batch.RowCount == 0 {
		return nil
	}
	if p.downstream == nil {
		return errors.New("anansi: delta pipeline has nil downstream")
	}

	lookup, err := ValidateItemBatch(batch, nil)
	if err != nil {
		return err
	}
	if len(batch.UniqueKeys) == 0 || p.store == nil {
		return p.downstream.WriteBatch(ctx, batch)
	}

	ukCols := sortedColumnIndices(batch.UniqueKeys, lookup)
	allCols := sortedColumnIndices(batch.Columns, lookup)
	effUpdateCols := effectiveUpdateColumns(batch, ukCols, allCols, lookup)

	var (
		hashDomain string
		hashCols   []namedColIndex
		schemaCols [][]namedColIndex
	)
	switch batch.Op {
	case OpSave:
		hashDomain = "save:"
		hashCols = allCols
		schemaCols = [][]namedColIndex{allCols, effUpdateCols}
	case OpUpdate:
		if len(effUpdateCols) == 0 {
			return p.downstream.WriteBatch(ctx, batch)
		}
		hashDomain = "update:"
		hashCols = effUpdateCols
		schemaCols = [][]namedColIndex{effUpdateCols}
	default:
		return p.downstream.WriteBatch(ctx, batch)
	}

	// Pass 1: compute row identity keys and resolve intra-batch duplicates via
	// last-write-wins so duplicate keys in one batch keep only the latest row.
	rowKeys := make([]string, batch.RowCount)
	lastIdx := make(map[string]int, batch.RowCount)
	for r := range batch.RowCount {
		rk := p.rowIdentityKey(batch, ukCols, r)
		rowKeys[r] = rk
		lastIdx[rk] = r
	}

	// Pass 2: hash winning rows and compare against FreshnessStore.
	changed := make([]deltaChangedRow, 0, len(lastIdx))
	for r := range batch.RowCount {
		rk := rowKeys[r]
		if lastIdx[rk] != r {
			continue
		}
		contentHash := hashRowContent(hashDomain, schemaCols, batch, hashCols, r)
		entry, found, getErr := p.store.Get(ctx, rk)
		if getErr != nil {
			if p.onStoreError != nil {
				p.onStoreError(getErr)
			}
			// Fail open: forward row when store is unavailable.
			entry = nil
		} else if found && entry != nil && entry.ContentHash == contentHash {
			continue
		}
		changed = append(changed, deltaChangedRow{
			rowIdx:      r,
			rowKey:      rk,
			contentHash: contentHash,
			existing:    entry,
		})
	}

	if len(changed) == 0 {
		return nil
	}

	deltaBatch := compactItemBatch(batch, changed)
	if err := p.downstream.WriteBatch(ctx, deltaBatch); err != nil {
		return err
	}

	// Post-write ordering: advance FreshnessStore strictly after downstream
	// write succeeds so retries re-attempt any failed persistence.
	now := time.Now().UTC()
	for _, ch := range changed {
		entry := &FreshnessEntry{ContentHash: ch.contentHash, UpdatedAt: now}
		if ch.existing != nil {
			entry.ETag = ch.existing.ETag
			entry.LastModified = ch.existing.LastModified
		}
		if setErr := p.store.Set(ctx, ch.rowKey, entry, p.ttl); setErr != nil && p.onStoreError != nil {
			p.onStoreError(setErr)
		}
	}
	return nil
}

// Close marks the DeltaPipeline closed without closing the caller-injected
// downstream Pipeline or FreshnessStore.
func (p *DeltaPipeline) Close() error {
	p.closed.Store(true)
	return nil
}

type namedColIndex struct {
	name string
	idx  int
}

func sortedColumnIndices(names []string, lookup ColLookup) []namedColIndex {
	cols := make([]namedColIndex, 0, len(names))
	for _, name := range names {
		if idx, ok := lookup.Index(name); ok {
			cols = append(cols, namedColIndex{name: name, idx: idx})
		}
	}
	slices.SortFunc(cols, func(a, b namedColIndex) int { return strings.Compare(a.name, b.name) })
	return slices.CompactFunc(cols, func(a, b namedColIndex) bool { return a.name == b.name })
}

func effectiveUpdateColumns(batch *ItemBatch, ukCols, allCols []namedColIndex, lookup ColLookup) []namedColIndex {
	var candidates []namedColIndex
	if len(batch.UpdateCols) == 0 {
		candidates = allCols
	} else {
		candidates = sortedColumnIndices(batch.UpdateCols, lookup)
	}
	out := make([]namedColIndex, 0, len(candidates))
	for _, col := range candidates {
		if !hasNamedCol(ukCols, col.name) {
			out = append(out, col)
		}
	}
	return out
}

func hasNamedCol(sorted []namedColIndex, name string) bool {
	_, ok := slices.BinarySearchFunc(sorted, name, func(c namedColIndex, target string) int {
		return strings.Compare(c.name, target)
	})
	return ok
}

func (p *DeltaPipeline) rowIdentityKey(batch *ItemBatch, ukCols []namedColIndex, rowIdx int) string {
	return p.keyPrefix + batch.Table + ":" + hashColumns(batch, ukCols, rowIdx)
}

func hashColumns(batch *ItemBatch, cols []namedColIndex, rowIdx int) string {
	ch := deltahash.NewSHA256()
	ch.WriteU64(uint64(len(cols)))
	for _, col := range cols {
		ch.WriteStr(col.name)
		ch.WriteValue(batch.Values[col.idx][rowIdx])
	}
	return ch.SumHex()
}

func hashRowContent(domain string, schemaLists [][]namedColIndex, batch *ItemBatch, valueCols []namedColIndex, rowIdx int) string {
	ch := deltahash.NewSHA256()
	ch.WriteStr(domain)
	ch.WriteU64(uint64(len(schemaLists)))
	for _, list := range schemaLists {
		ch.WriteU64(uint64(len(list)))
		for _, col := range list {
			ch.WriteStr(col.name)
		}
	}
	ch.WriteU64(uint64(len(valueCols)))
	for _, col := range valueCols {
		ch.WriteStr(col.name)
		ch.WriteValue(batch.Values[col.idx][rowIdx])
	}
	return domain + ch.SumHex()
}

func compactItemBatch(batch *ItemBatch, changed []deltaChangedRow) *ItemBatch {
	out := &ItemBatch{
		Table:      batch.Table,
		Op:         batch.Op,
		Columns:    slices.Clone(batch.Columns),
		UniqueKeys: slices.Clone(batch.UniqueKeys),
		UpdateCols: slices.Clone(batch.UpdateCols),
		RowCount:   len(changed),
		Values:     make([][]any, len(batch.Columns)),
	}
	for c := range batch.Columns {
		colVals := make([]any, len(changed))
		src := batch.Values[c]
		for i, ch := range changed {
			colVals[i] = src[ch.rowIdx]
		}
		out.Values[c] = colVals
	}
	if len(batch.RawItems) == batch.RowCount {
		raw := make([]any, len(changed))
		for i, ch := range changed {
			raw[i] = batch.RawItems[ch.rowIdx]
		}
		out.RawItems = raw
	}
	return out
}
