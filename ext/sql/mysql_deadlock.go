package sql

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/ShellMonster/anansi-spider/anansi"
	"github.com/go-sql-driver/mysql"
)

const (
	// DefaultMySQLMaxDeadlockRetries is the default retry budget for transient
	// InnoDB deadlocks (Error 1213 / SQLSTATE 40001) and lock-wait timeouts
	// (Error 1205).
	DefaultMySQLMaxDeadlockRetries = 3

	// DefaultMySQLDeadlockBaseBackoff is the initial backoff base delay before
	// retrying a deadlocked MySQL chunk write.
	DefaultMySQLDeadlockBaseBackoff = 15 * time.Millisecond

	mysqlErrLockWaitTimeout uint16 = 1205
	mysqlErrLockDeadlock    uint16 = 1213
)

var sqlStateSerializationFailure = [5]byte{'4', '0', '0', '0', '1'}

// isMySQLDeadlockError reports whether err represents a transient MySQL InnoDB
// deadlock (Error 1213 / SQLSTATE 40001) or lock-wait timeout (Error 1205).
func isMySQLDeadlockError(err error) bool {
	if err == nil {
		return false
	}
	var myErr *mysql.MySQLError
	if errors.As(err, &myErr) && myErr != nil {
		if myErr.Number == mysqlErrLockDeadlock || myErr.Number == mysqlErrLockWaitTimeout {
			return true
		}
		if myErr.SQLState == sqlStateSerializationFailure {
			return true
		}
	}
	return false
}

func (p *MySQLPipeline) retryMySQLDeadlock(ctx context.Context, op func() error) error {
	return retryMySQLDeadlock(ctx, p.cfg.MaxDeadlockRetries, p.cfg.DeadlockBaseBackoff, op)
}

func retryDefaultMySQLDeadlock(ctx context.Context, op func() error) error {
	return retryMySQLDeadlock(ctx, DefaultMySQLMaxDeadlockRetries, DefaultMySQLDeadlockBaseBackoff, op)
}

func retryMySQLDeadlock(ctx context.Context, maxRetries int, baseBackoff time.Duration, op func() error) error {
	if maxRetries < 0 {
		maxRetries = 0
	}
	if baseBackoff <= 0 {
		baseBackoff = DefaultMySQLDeadlockBaseBackoff
	}
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := op()
		if err == nil {
			return nil
		}
		if attempt >= maxRetries || !isMySQLDeadlockError(err) {
			return err
		}
		step := anansi.ExponentialBackoff(baseBackoff, baseBackoff<<3, attempt)
		delay := step
		if half := step / 2; half > 0 {
			delay = half + time.Duration(rand.Int64N(int64(step)))
		}
		if err := anansi.SleepContext(ctx, delay); err != nil {
			return err
		}
	}
}

// sortMySQLRowsByKeys deterministically sorts row-major normalized MySQL
// arguments in ascending order of their UniqueKeys tuple (NULLS LAST) using a
// stable sort so concurrent workers acquire InnoDB index/gap locks in the same
// order and duplicate keys preserve relative write order.
// Already-sorted inputs take a zero-allocation fast path.
func sortMySQLRowsByKeys(normArgs []any, numCols, rowCount int, keyCols []int) []any {
	if rowCount <= 1 || len(keyCols) == 0 {
		return normArgs
	}

	sortedAlready := true
	for r := 1; r < rowCount; r++ {
		if compareMySQLRowKeys(normArgs, numCols, keyCols, r-1, r) > 0 {
			sortedAlready = false
			break
		}
	}
	if sortedAlready {
		return normArgs
	}

	order := make([]int, rowCount)
	for i := range rowCount {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int {
		return compareMySQLRowKeys(normArgs, numCols, keyCols, a, b)
	})

	sorted := make([]any, rowCount*numCols)
	for dst, src := range order {
		copy(sorted[dst*numCols:(dst+1)*numCols], normArgs[src*numCols:(src+1)*numCols])
	}
	return sorted
}

func compareMySQLRowKeys(normArgs []any, numCols int, keyCols []int, rowA, rowB int) int {
	baseA := rowA * numCols
	baseB := rowB * numCols
	for _, col := range keyCols {
		if c := compareMySQLKeyValue(normArgs[baseA+col], normArgs[baseB+col]); c != 0 {
			return c
		}
	}
	return 0
}

func compareMySQLKeyValue(a, b any) int {
	ra := mysqlKeyTypeRank(a)
	rb := mysqlKeyTypeRank(b)
	if ra != rb {
		return cmp.Compare(ra, rb)
	}
	switch ra {
	case 8: // both nil
		return 0
	case 1:
		ab, bb := a.(bool), b.(bool)
		if ab == bb {
			return 0
		}
		if !ab {
			return -1
		}
		return 1
	case 2:
		return compareMySQLIntPair(a, b)
	case 3:
		return cmp.Compare(asFloat64(a), asFloat64(b))
	case 4:
		return cmp.Compare(a.(string), b.(string))
	case 5:
		return bytes.Compare(a.([]byte), b.([]byte))
	case 6:
		return a.(time.Time).Compare(b.(time.Time))
	default:
		return cmp.Compare(fmt.Sprint(a), fmt.Sprint(b))
	}
}

func mysqlKeyTypeRank(v any) int {
	if v == nil {
		return 8 // NULLS LAST
	}
	switch v.(type) {
	case bool:
		return 1
	case int, int8, int16, int32, int64, uint64:
		return 2
	case float32, float64:
		return 3
	case string:
		return 4
	case []byte:
		return 5
	case time.Time:
		return 6
	default:
		return 7
	}
}

func compareMySQLIntPair(a, b any) int {
	ai, aSigned := asInt64(a)
	bi, bSigned := asInt64(b)
	if aSigned && bSigned {
		return cmp.Compare(ai, bi)
	}
	if aSigned {
		if ai < 0 {
			return -1
		}
		return cmp.Compare(uint64(ai), b.(uint64))
	}
	if bSigned {
		if bi < 0 {
			return 1
		}
		return cmp.Compare(a.(uint64), uint64(bi))
	}
	return cmp.Compare(a.(uint64), b.(uint64))
}

func asInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	default:
		return 0, false
	}
}

func asFloat64(v any) float64 {
	switch x := v.(type) {
	case float32:
		return float64(x)
	case float64:
		return x
	default:
		return 0
	}
}
