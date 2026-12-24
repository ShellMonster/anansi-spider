// Package mongo provides a high-performance, idempotent MongoDB anansi.Pipeline
// built on go.mongodb.org/mongo-driver/v2. It consumes columnar anansi.ItemBatch
// values directly into ordered bson.D BulkWrite models (or native RawItems)
// without intermediate map[string]any allocations (ADR-07, ADR-12, Invariant 5).
package mongo
