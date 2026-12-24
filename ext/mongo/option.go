package mongo

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
)

const (
	// DefaultMaxModelsPerBulk is the default BulkWrite chunk size, chosen to
	// stay well below MongoDB's 16 MiB BSON command size and 100,000 op limits.
	DefaultMaxModelsPerBulk = 1000

	// MongoMaxModelsPerBulk is MongoDB's maximum write operations per BulkWrite.
	MongoMaxModelsPerBulk = 100_000

	// DefaultCloseTimeout bounds Client.Disconnect when CloseClient is enabled.
	DefaultCloseTimeout = 5 * time.Second

	// maxCollectionNameLen bounds MongoDB collection names.
	maxCollectionNameLen = 255

	// maxEnsuredIndexCache caps the per-pipeline AutoEnsureUniqueIndex cache.
	maxEnsuredIndexCache = 1024
)

// ConflictPolicy controls how OpSave handles duplicate key collisions. Per
// System Invariant 5, MongoPipeline defaults to ConflictUpsert.
type ConflictPolicy uint8

const (
	// ConflictUpsert updates existing documents on UniqueKeys via $set with
	// Upsert: true. This is the zero-value default.
	ConflictUpsert ConflictPolicy = iota

	// ConflictIgnore atomically inserts absent documents via $setOnInsert with
	// Upsert: true when UniqueKeys are provided, or ignores pure duplicate-key
	// errors on unordered InsertOne BulkWrites when UniqueKeys are absent.
	ConflictIgnore
)

// String returns a human-readable policy name.
func (c ConflictPolicy) String() string {
	switch c {
	case ConflictUpsert:
		return "upsert"
	case ConflictIgnore:
		return "ignore"
	default:
		return fmt.Sprintf("conflict_policy(%d)", c)
	}
}

// Common sentinel errors returned by ext/mongo.
var (
	ErrNilDatabase       = errors.New("anansi/mongo: nil MongoDB database")
	ErrNilCollection     = errors.New("anansi/mongo: nil MongoDB collection")
	ErrPipelineClosed    = anansi.ErrPipelineClosed
	ErrInvalidCollection = errors.New("anansi/mongo: invalid MongoDB collection name")
	ErrInvalidFieldName  = errors.New("anansi/mongo: invalid MongoDB field name")
	ErrInvalidConfig     = errors.New("anansi/mongo: invalid configuration")
	ErrMalformedBatch    = errors.New("anansi/mongo: malformed ItemBatch")
	ErrMissingUniqueKeys = errors.New("anansi/mongo: OpUpdate requires non-empty UniqueKeys")
	ErrNoUpdateColumns   = errors.New("anansi/mongo: OpUpdate requires at least one non-key UpdateCol")
	ErrUnsupportedOp     = errors.New("anansi/mongo: unsupported write operation")
)

// Config configures a MongoPipeline.
type Config struct {
	// ConflictPolicy controls OpSave conflict handling. Defaults to
	// ConflictUpsert (Invariant 5).
	ConflictPolicy ConflictPolicy

	// MaxModelsPerBulk limits the number of WriteModels sent in a single
	// BulkWrite call. Defaults to DefaultMaxModelsPerBulk (1000) and is
	// clamped to MongoMaxModelsPerBulk (100000).
	MaxModelsPerBulk int

	// UseRawItems uses batch.RawItems directly for OpSave document payloads
	// (native BSON struct encoding) instead of rebuilding bson.D from
	// batch.Columns/batch.Values. Falls back to columnar bson.D when RawItems
	// is empty. Defaults to false.
	UseRawItems bool

	// UpsertOnUpdate sets Upsert(true) on OpUpdate UpdateOneModels when true.
	// Defaults to false so OpUpdate only modifies existing documents.
	UpsertOnUpdate bool

	// Ordered sets the BulkWrite ordered option for keyed updates and upserts.
	// Defaults to false for higher server throughput. OpSave without UniqueKeys
	// and OpSave with ConflictIgnore always execute unordered (SetOrdered(false))
	// so duplicate keys never abort subsequent operations in the chunk.
	Ordered bool

	// BypassDocumentValidation enables MongoDB's bypassDocumentValidation
	// BulkWrite option when true.
	BypassDocumentValidation bool

	// AutoEnsureUniqueIndex lazily creates a unique index on (batch.Table,
	// batch.UniqueKeys) once per distinct key signature before writing.
	// Defaults to false.
	AutoEnsureUniqueIndex bool

	// CloseClient disconnects the underlying *mongo.Client on Close() when
	// true. Defaults to false because clients are frequently shared across
	// pipelines or components.
	CloseClient bool

	// CloseTimeout bounds Client.Disconnect when CloseClient is true.
	// Defaults to DefaultCloseTimeout (5s).
	CloseTimeout time.Duration
}

// DefaultConfig returns production-tuned MongoPipeline defaults.
func DefaultConfig() Config {
	return Config{
		ConflictPolicy:   ConflictUpsert,
		MaxModelsPerBulk: DefaultMaxModelsPerBulk,
		CloseTimeout:     DefaultCloseTimeout,
	}
}

func (c *Config) normalize() error {
	switch c.ConflictPolicy {
	case ConflictUpsert, ConflictIgnore:
	default:
		return fmt.Errorf("%w: unknown ConflictPolicy %d", ErrInvalidConfig, c.ConflictPolicy)
	}
	if c.MaxModelsPerBulk <= 0 {
		c.MaxModelsPerBulk = DefaultMaxModelsPerBulk
	}
	if c.MaxModelsPerBulk > MongoMaxModelsPerBulk {
		c.MaxModelsPerBulk = MongoMaxModelsPerBulk
	}
	if c.CloseTimeout <= 0 {
		c.CloseTimeout = DefaultCloseTimeout
	}
	return nil
}

// Option customizes a MongoPipeline created by NewMongoPipeline.
type Option func(*Config)

// WithConflictPolicy sets the OpSave conflict policy (default ConflictUpsert).
func WithConflictPolicy(policy ConflictPolicy) Option {
	return func(c *Config) { c.ConflictPolicy = policy }
}

// WithMaxModelsPerBulk sets the maximum BulkWrite models per chunk (default 1000).
func WithMaxModelsPerBulk(n int) Option {
	return func(c *Config) { c.MaxModelsPerBulk = n }
}

// WithUseRawItems toggles direct native BSON struct encoding of batch.RawItems
// on OpSave instead of building bson.D documents from columnar Values.
func WithUseRawItems(enabled bool) Option {
	return func(c *Config) { c.UseRawItems = enabled }
}

// WithUpsertOnUpdate toggles Upsert on OpUpdate models (default false).
func WithUpsertOnUpdate(enabled bool) Option {
	return func(c *Config) { c.UpsertOnUpdate = enabled }
}

// WithOrdered toggles ordered BulkWrite execution for keyed upserts and updates
// (default false). OpSave with ConflictIgnore or without UniqueKeys always runs
// unordered so duplicate key collisions never drop trailing operations.
func WithOrdered(ordered bool) Option {
	return func(c *Config) { c.Ordered = ordered }
}

// WithBypassDocumentValidation toggles MongoDB's bypassDocumentValidation flag.
func WithBypassDocumentValidation(bypass bool) Option {
	return func(c *Config) { c.BypassDocumentValidation = bypass }
}

// WithAutoEnsureUniqueIndex enables lazy unique index creation per collection
// and UniqueKeys signature prior to BulkWrite.
func WithAutoEnsureUniqueIndex(enabled bool) Option {
	return func(c *Config) { c.AutoEnsureUniqueIndex = enabled }
}

// WithCloseClient controls whether Close() disconnects the underlying MongoDB client.
func WithCloseClient(closeClient bool) Option {
	return func(c *Config) { c.CloseClient = closeClient }
}

// WithCloseTimeout sets the timeout passed to Client.Disconnect on Close().
func WithCloseTimeout(d time.Duration) Option {
	return func(c *Config) { c.CloseTimeout = d }
}

// ValidateCollectionName checks that name is a valid MongoDB user collection
// name: non-empty, <= 255 bytes, no leading/trailing whitespace or dots, no
// consecutive dots, no '$' or NUL/control bytes, and not reserved under
// "system.".
func ValidateCollectionName(name string) error {
	if len(name) == 0 || len(name) > maxCollectionNameLen {
		return fmt.Errorf("%w: %q", ErrInvalidCollection, name)
	}
	if strings.TrimSpace(name) != name {
		return fmt.Errorf("%w: %q", ErrInvalidCollection, name)
	}
	if strings.HasPrefix(name, "system.") {
		return fmt.Errorf("%w: reserved prefix %q", ErrInvalidCollection, name)
	}
	if name[0] == '.' || name[len(name)-1] == '.' || strings.Contains(name, "..") {
		return fmt.Errorf("%w: %q", ErrInvalidCollection, name)
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c == 0 || c == '$' || c < 0x20 || c == 0x7f {
			return fmt.Errorf("%w: %q", ErrInvalidCollection, name)
		}
	}
	return nil
}

// validateFieldName rejects empty names, NUL bytes, malformed dot paths, and
// '$'-prefixed path segments to prevent NoSQL operator injection.
func validateFieldName(name string) error {
	if len(name) == 0 {
		return fmt.Errorf("%w: empty field name", ErrInvalidFieldName)
	}
	if name[0] == '.' || name[len(name)-1] == '.' {
		return fmt.Errorf("%w: %q", ErrInvalidFieldName, name)
	}
	segStart := true
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c == 0 {
			return fmt.Errorf("%w: %q", ErrInvalidFieldName, name)
		}
		if segStart {
			if c == '$' || c == '.' {
				return fmt.Errorf("%w: %q", ErrInvalidFieldName, name)
			}
			segStart = false
			continue
		}
		if c == '.' {
			segStart = true
		}
	}
	return nil
}

// validateNoPathConflicts rejects overlapping ancestor/descendant dotted field
// paths (e.g., "meta" and "meta.sku", or "_id" and "_id.tenant") that would
// trigger MongoDB Error 40 (ConflictingUpdateOperators).
func validateNoPathConflicts(paths []string) error {
	if len(paths) < 2 {
		return nil
	}
	hasDot := false
	for _, p := range paths {
		if strings.IndexByte(p, '.') >= 0 {
			hasDot = true
			break
		}
	}
	if !hasDot {
		return nil
	}
	set := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		set[p] = struct{}{}
	}
	for _, p := range paths {
		for i := 0; i < len(p); i++ {
			if p[i] != '.' {
				continue
			}
			anc := p[:i]
			if _, conflict := set[anc]; conflict {
				return fmt.Errorf("%w: conflicting nested field paths %q and %q",
					ErrInvalidFieldName, anc, p)
			}
		}
	}
	return nil
}
