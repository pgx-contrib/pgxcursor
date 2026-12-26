package pgxcursor

import (
	"time"

	"github.com/jackc/pgx/v5"
)

const defaultCloseTimeout = 5 * time.Second

// Option configures a [Querier].
type Option func(*config)

type config struct {
	capacity     int
	txOptions    *pgx.TxOptions
	closeTimeout time.Duration
	hold         bool
	scroll       *bool
}

var defaultConfig = newConfig()

func newConfig(opts ...Option) *config {
	cfg := &config{
		closeTimeout: defaultCloseTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	return cfg
}

// WithCapacity sets the maximum number of rows fetched per server round-trip
// (`FETCH N`). When 0 (default), `FETCH NEXT` is used. Negative values are
// treated as 0.
func WithCapacity(n int) Option {
	return func(c *config) {
		if n > 0 {
			c.capacity = n
		} else {
			c.capacity = 0
		}
	}
}

// WithTxOptions sets the [pgx.TxOptions] passed to `BeginTx` when the
// underlying [Queryable] supports `BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)`.
func WithTxOptions(txOpts pgx.TxOptions) Option {
	cp := txOpts
	return func(c *config) {
		opts := cp
		c.txOptions = &opts
	}
}

// WithCloseTimeout sets the timeout applied when rolling back the cursor
// transaction in [Rows.Close] (default 5s). Non-positive values are ignored.
func WithCloseTimeout(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.closeTimeout = d
		}
	}
}

// WithHold configures whether the cursor is declared `WITH HOLD` (disabled by default).
func WithHold(enabled bool) Option {
	return func(c *config) {
		c.hold = enabled
	}
}

// WithScroll configures whether the cursor is declared `SCROLL` (true) or
// `NO SCROLL` (false). When unset, the clause is omitted.
func WithScroll(enabled bool) Option {
	return func(c *config) {
		v := enabled
		c.scroll = &v
	}
}
